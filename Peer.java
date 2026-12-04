import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Stage 4 peer.
 *
 * Usage:
 *   java Peer <trackerHost> <trackerPort> <myListenPort> <downloadNeighborHost> <downloadNeighborPort> <fileName>
 */
public class Peer {
    private static final int MAX_CHUNK_BYTES = 1024 * 1024;
    private static final long RETRY_MS = 1000;
    private static final long POLL_MS = 300;

    private static final TreeSet<Integer> have = new TreeSet<>();
    private static Path peerDir;
    private static Path chunkDir;
    private static Path summaryFile;
    private static int totalChunks;
    private static int listenPort;
    private static String fileName;
    private static String tag;

    public static void main(String[] args) throws Exception {
        if (args.length != 6) {
            System.out.println("Usage: java Peer <trackerHost> <trackerPort> <myListenPort> "
                    + "<downloadNeighborHost> <downloadNeighborPort> <fileName>");
            return;
        }
        String trackerHost = args[0];
        int trackerPort = Integer.parseInt(args[1]);
        listenPort = Integer.parseInt(args[2]);
        String dHost = args[3];
        int dPort = Integer.parseInt(args[4]);
        fileName = args[5];

        tag = "[peer:" + listenPort + "] ";
        peerDir = Paths.get("peer_" + listenPort);
        chunkDir = peerDir.resolve("chunks");
        summaryFile = peerDir.resolve("chunk_list.txt");
        prepareDirs();

        // Step 2-4: get an initial set of chunks from the tracker.
        downloadFromTracker(trackerHost, trackerPort);

        // Step 5: two threads - upload server and download client.
        Thread uploader = new Thread(Peer::runUploader, "uploader");
        Thread downloader = new Thread(() -> runDownloader(dHost, dPort), "downloader");
        uploader.start();
        downloader.start();

        downloader.join();
        log("Download finished; staying up until my upload neighbor is done...");
        uploader.join();
        log("Finished.");
    }

    // ------------------------------------------------------------------
    // Peer <-> tracker (Stage 3 protocol, client side)
    // ------------------------------------------------------------------
    private static void downloadFromTracker(String host, int port) throws IOException {
        try (Socket socket = new Socket(host, port)) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

            out.writeUTF("rdy");
            out.flush();
            if (!in.readUTF().equals("rdy")) {
                throw new IOException("Tracker did not accept communication");
            }

            out.writeUTF(fileName);
            out.flush();
            String echoed = in.readUTF();
            if (!echoed.equals(fileName)) {
                out.writeUTF("close");
                out.flush();
                throw new IOException("Tracker serves '" + echoed + "', not '" + fileName + "'");
            }

            out.writeUTF("# of chunks");
            out.flush();
            // Tracker_4 sends the TOTAL chunk count first, then this peer's allocation.
            totalChunks = in.readInt();
            int assigned = in.readInt();
            if (totalChunks <= 0 || assigned < 0 || assigned > totalChunks) {
                throw new IOException("Tracker sent invalid chunk counts (total=" + totalChunks
                        + ", assigned=" + assigned + ")");
            }
            log("Tracker will send " + assigned + " chunks (file has " + totalChunks + " in total)");

            out.writeUTF("rdyD");
            out.flush();

            int received = 0;
            while (received < assigned) {
                int index = in.readInt();
                int size = in.readInt();
                checkChunkHeader(index, size);
                byte[] data = new byte[size];
                in.readFully(data);
                storeChunk(index, data);
                received++;
                log("Received chunk " + index + " from tracker (" + size + " bytes) ["
                        + received + "/" + assigned + "]");
                if (received < assigned) {
                    out.writeUTF("next");
                    out.flush();
                }
            }
            out.writeUTF("close");
            out.flush();
        }
        log("Summary file written: " + summaryFile.toAbsolutePath());
    }

    // ------------------------------------------------------------------
    // Upload thread: acts as the server for my upload neighbor (the DPeer)
    // ------------------------------------------------------------------
    private static void runUploader() {
        try (ServerSocket serverSocket = new ServerSocket(listenPort)) {
            log("Upload thread listening on port " + listenPort);
            try (
                Socket socket = serverSocket.accept();
                DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))
            ) {
                log("Upload neighbor connected from " + socket.getRemoteSocketAddress());

                if (!in.readUTF().equals("rdy")) {
                    return;
                }
                out.writeUTF("rdy");
                out.flush();

                while (true) {
                    String cmd = in.readUTF();

                    if (cmd.equals("chunkIDList")) {
                        log("Received request for my chunk ID list");
                        List<Integer> list = snapshot();
                        out.writeInt(list.size());
                        for (int id : list) {
                            out.writeInt(id);
                        }
                        out.flush();
                        log("Sent chunk ID list (" + list.size() + " chunks)");

                    } else if (cmd.equals("rdyD")) {
                        // Neighbor sends chunk indexes until it sends -1.
                        while (true) {
                            int id = in.readInt();
                            if (id < 0) {
                                break;
                            }
                            log("Received request for chunk " + id);
                            byte[] data = Files.readAllBytes(chunkPath(id));
                            out.writeInt(data.length);
                            out.write(data);
                            out.flush();
                            log("Sent chunk " + id + " (" + data.length + " bytes)");
                        }

                    } else if (cmd.equals("close")) {
                        log("Upload neighbor closed the connection");
                        return;
                    } else {
                        log("Unknown command from upload neighbor: " + cmd);
                        return;
                    }
                }
            }
        } catch (IOException e) {
            log("Upload thread stopped: " + e);
        }
    }

    // ------------------------------------------------------------------
    // Download thread: acts as the client for my download neighbor (the UPeer)
    // ------------------------------------------------------------------
    private static void runDownloader(String host, int port) {
        try (Socket socket = connectWithRetry(host, port)) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

            out.writeUTF("rdy");
            out.flush();
            if (!in.readUTF().equals("rdy")) {
                log("Download neighbor did not accept communication");
                return;
            }

            while (!isComplete()) {
                // Ask for the neighbor's chunk ID list.
                out.writeUTF("chunkIDList");
                out.flush();
                log("Requested chunk ID list from download neighbor");
                int n = in.readInt();
                Set<Integer> theirs = new TreeSet<>();
                for (int i = 0; i < n; i++) {
                    theirs.add(in.readInt());
                }
                log("Received chunk ID list (" + n + " chunks)");

                // Work out which chunks I'm missing that they have.
                List<Integer> missing = new ArrayList<>();
                synchronized (have) {
                    for (int id : theirs) {
                        if (!have.contains(id)) {
                            missing.add(id);
                        }
                    }
                }

                if (missing.isEmpty()) {
                    Thread.sleep(POLL_MS); // neighbor has nothing new yet; ask again shortly
                    continue;
                }

                out.writeUTF("rdyD");
                out.flush();
                for (int id : missing) {
                    out.writeInt(id);
                    out.flush();
                    log("Requested chunk " + id);
                    int size = in.readInt();
                    checkChunkHeader(id, size);
                    byte[] data = new byte[size];
                    in.readFully(data);
                    storeChunk(id, data);
                    log("Received chunk " + id + " (" + size + " bytes) [have " + count() + "/"
                            + totalChunks + "]");
                }
                out.writeInt(-1);
                out.flush();
            }

            out.writeUTF("close");
            out.flush();
        } catch (Exception e) {
            log("Download thread stopped: " + e);
            return;
        }

        try {
            combineChunks();
        } catch (IOException e) {
            log("Could not combine chunks: " + e);
        }
    }

    private static Socket connectWithRetry(String host, int port) throws InterruptedException {
        while (true) {
            try {
                Socket s = new Socket(host, port);
                log("Connected to download neighbor " + host + ":" + port);
                return s;
            } catch (IOException e) {
                log("Download neighbor " + host + ":" + port + " not up yet, retrying...");
                Thread.sleep(RETRY_MS);
            }
        }
    }

    // ------------------------------------------------------------------
    // Local chunk storage helpers
    // ------------------------------------------------------------------
    private static void prepareDirs() throws IOException {
        Files.createDirectories(chunkDir);

        // Remove leftovers from a previous run so stale chunks aren't mistaken for new ones.
        try (Stream<Path> old = Files.list(chunkDir)) {
            for (Path p : old.collect(Collectors.toList())) {
                Files.delete(p);
            }
        }
    }

    private static Path chunkPath(int id) {
        return chunkDir.resolve("chunk_" + id + ".dat");
    }

    private static void checkChunkHeader(int index, int size) throws IOException {
        if (index < 0 || index >= totalChunks) {
            throw new IOException("Invalid chunk index " + index);
        }
        if (size < 0 || size > MAX_CHUNK_BYTES) {
            throw new IOException("Invalid chunk size " + size);
        }
    }

    /** Saves a chunk as its own file and updates the summary file. */
    private static void storeChunk(int id, byte[] data) throws IOException {
        Files.write(chunkPath(id), data);
        synchronized (have) {
            have.add(id);
            writeSummary();
        }
    }

    private static void writeSummary() throws IOException {
        String ids = have.stream().map(String::valueOf).collect(Collectors.joining(" "));
        Files.writeString(summaryFile, ids + System.lineSeparator());
    }

    private static List<Integer> snapshot() {
        synchronized (have) {
            return new ArrayList<>(have);
        }
    }

    private static int count() {
        synchronized (have) {
            return have.size();
        }
    }

    private static boolean isComplete() {
        return count() == totalChunks;
    }

    private static void combineChunks() throws IOException {
        Path target = peerDir.resolve(Paths.get(fileName).getFileName());
        long total = 0;
        try (OutputStream fileOut = Files.newOutputStream(target)) {
            for (int i = 0; i < totalChunks; i++) {
                byte[] data = Files.readAllBytes(chunkPath(i));
                fileOut.write(data);
                total += data.length;
            }
        }
        log("Combined " + totalChunks + " chunks (" + total + " bytes) into " + target.toAbsolutePath());
    }

    private static void log(String msg) {
        System.out.println(tag + msg);
    }
}
