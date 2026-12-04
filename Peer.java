import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Stage 4 - Peer
 *
 * Usage: java Peer <peerId> <trackerHost> <trackerPort> <listenPort> <downloadHost> <downloadPort> <fileName>
 *
 *   peerId        0,1,2,... only used to name this peer's directory (peer<id>/)
 *   fileName      name of the shared file exactly as the tracker has it (e.g. p2p_test.bin);
 *                 Tracker_4 checks it, as in the Stage 3 protocol
 *   listenPort    port this peer's UPLOAD thread listens on (its upload neighbor connects here)
 *   downloadHost/Port  address of this peer's DOWNLOAD neighbor (the peer whose listenPort it connects to)
 *
 * Ring example (5 peers on one machine, listen ports 13000..13004): peer i downloads from
 * peer (i-1) mod 5, i.e. chunks flow 0 -> 1 -> 2 -> 3 -> 4 -> 0.  run_stage4.sh does this for you.
 *
 * Steps:
 *   1. Connect to tracker (Stage 3 protocol), receive a random share of the chunks, store each as its own file.
 *   2. Write summary file listing the chunk IDs held.
 *   3. Start two threads:  UPLOAD   - listens, answers the upload neighbor's chunk-ID-list / chunk requests
 *                          DOWNLOAD - connects to the download neighbor, fetches the chunks it is missing
 *   4. When every chunk is present, combine them into the final file. The peer stays alive until its
 *      upload neighbor has also finished (it sends "close"), so nobody gets stranded.
 *
 * Peer <-> peer protocol (DPeer = downloader, UPeer = uploader):
 *   DPeer: "rdy"          UPeer: "rdy"
 *   DPeer: "chunkIDList"  UPeer: <count>, <id>, <id>, ...
 *   DPeer: "rdyD"         (only if it found missing chunks)
 *   DPeer: <chunk index>  UPeer: <chunk size>, <chunk bytes>        (repeated for each missing chunk)
 *   DPeer: -1             (end of this batch)
 *   ... DPeer asks for an updated "chunkIDList" and repeats until it has everything ...
 *   DPeer: "close"
 */
public class Peer {
    static int id;
    static Path baseDir, chunkDir, summaryFile;
    static final ConcurrentSkipListSet<Integer> have = new ConcurrentSkipListSet<>();
    static volatile int totalChunks = -1;
    static String fileName;
    static final CountDownLatch uploadNeighborDone = new CountDownLatch(1);

    static void log(String msg) { System.out.println("[peer " + id + "] " + msg); }

    // ---------- chunk storage (each chunk = one file, plus a summary file) ----------

    static void storeChunk(int index, byte[] data) throws IOException {
        Files.write(chunkDir.resolve("chunk_" + index), data);
        have.add(index); // advertised only after the file is completely on disk
        writeSummary();
    }

    static synchronized void writeSummary() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (int c : have) sb.append(c).append(' ');
        Files.writeString(summaryFile, sb.toString().trim() + "\n");
    }

    static boolean complete() { return totalChunks >= 0 && have.size() == totalChunks; }

    // ---------- main ----------

    public static void main(String[] args) throws Exception {
        if (args.length < 7) {
            System.out.println("Usage: java Peer <peerId> <trackerHost> <trackerPort> <listenPort> <downloadHost> <downloadPort> <fileName>");
            return;
        }
        id = Integer.parseInt(args[0]);
        String trackerHost = args[1];
        int trackerPort = Integer.parseInt(args[2]);
        int listenPort = Integer.parseInt(args[3]);
        String dlHost = args[4];
        int dlPort = Integer.parseInt(args[5]);
        String requestedName = args[6];

        baseDir = Paths.get("peer" + id);
        chunkDir = baseDir.resolve("chunks");
        summaryFile = baseDir.resolve("summary.txt");
        Files.createDirectories(chunkDir);

        // Step 1-2: get a share from the tracker, write the summary file
        downloadFromTracker(trackerHost, trackerPort, requestedName);
        writeSummary();
        log("summary file written: " + have.size() + " chunks held (" + summaryFile + ")");

        // Step 3: upload thread + download thread
        ServerSocket serverSocket = new ServerSocket(listenPort);
        Thread uploadThread = new Thread(() -> uploadLoop(serverSocket), "upload");
        uploadThread.setDaemon(true);
        uploadThread.start();
        Thread downloadThread = new Thread(() -> downloadLoop(dlHost, dlPort), "download");
        downloadThread.start();

        // Step 4: wait for all chunks, combine, then wait for our upload neighbor to finish too
        downloadThread.join();
        combine();
        log("waiting for upload neighbor to finish before exiting...");
        uploadNeighborDone.await();
        log("done.");
        serverSocket.close();
        System.exit(0);
    }

    // ---------- tracker phase (Stage 3 protocol) ----------

    static void downloadFromTracker(String host, int port, String requestedName) throws IOException {
        try (Socket s = new Socket(host, port)) {
            s.setTcpNoDelay(true);
            DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));

            out.writeUTF("rdy"); out.flush();
            String r = in.readUTF();
            if (!r.equals("rdy")) throw new IOException("tracker refused: " + r);

            out.writeUTF(requestedName); out.flush();   // Tracker_4 expects the real file name
            fileName = in.readUTF();
            if (fileName.startsWith("ERROR"))
                throw new IOException("tracker replied: " + fileName);

            out.writeUTF("# of chunks"); out.flush();
            totalChunks = in.readInt();                 // Tracker_4 sends the file's total first...
            int mine = in.readInt();                    // ...then how many chunks are assigned to this peer
            log("tracker file '" + fileName + "' has " + totalChunks + " chunks; I will receive " + mine);

            out.writeUTF("rdyD"); out.flush();
            for (int i = 0; i < mine; i++) {
                int index = in.readInt();
                int size = in.readInt();
                byte[] data = new byte[size];
                in.readFully(data);
                storeChunk(index, data);
                log("received chunk " + index + " from tracker (" + size + " bytes)");
                if (i < mine - 1) { out.writeUTF("next"); out.flush(); }
            }
            out.writeUTF("close"); out.flush();
        }
    }

    // ---------- UPLOAD side: act as a server for the upload neighbor ----------

    static void uploadLoop(ServerSocket serverSocket) {
        try {
            while (true) {
                Socket s = serverSocket.accept();
                Thread t = new Thread(() -> serveNeighbor(s), "upload-conn");
                t.setDaemon(true);
                t.start();
            }
        } catch (IOException e) {
            // socket closed at shutdown
        }
    }

    static void serveNeighbor(Socket s) {
        try (s) {
            s.setTcpNoDelay(true);
            DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));

            if (!in.readUTF().equals("rdy")) return;
            out.writeUTF("rdy"); out.flush();
            log("upload neighbor connected");

            while (true) {
                String cmd = in.readUTF();
                switch (cmd) {
                    case "chunkIDList": {
                        log("received request for my chunk ID list");
                        List<Integer> snapshot = new ArrayList<>(have);
                        out.writeInt(snapshot.size());
                        for (int c : snapshot) out.writeInt(c);
                        out.flush();
                        log("sent chunk ID list (" + snapshot.size() + " chunks)");
                        break;
                    }
                    case "rdyD": {
                        int idx;
                        while ((idx = in.readInt()) >= 0) {
                            log("received request for chunk " + idx);
                            if (!have.contains(idx)) { out.writeInt(-1); out.flush(); continue; }
                            byte[] data = Files.readAllBytes(chunkDir.resolve("chunk_" + idx));
                            out.writeInt(data.length);
                            out.write(data);
                            out.flush();
                            log("sent chunk " + idx + " (" + data.length + " bytes) to upload neighbor");
                        }
                        break;
                    }
                    case "close":
                        log("upload neighbor closed the connection (it has every chunk)");
                        uploadNeighborDone.countDown();
                        return;
                    default:
                        log("unknown command from neighbor: " + cmd);
                        return;
                }
            }
        } catch (IOException e) {
            log("upload connection ended: " + e.getMessage());
            uploadNeighborDone.countDown(); // neighbor vanished; don't hang forever
        }
    }

    // ---------- DOWNLOAD side: act as a client of the download neighbor ----------

    static void downloadLoop(String host, int port) {
        try {
            Socket s = connectWithRetry(host, port);
            try (s) {
                s.setTcpNoDelay(true);
                DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));

                out.writeUTF("rdy"); out.flush();
                if (!in.readUTF().equals("rdy")) throw new IOException("download neighbor not ready");
                log("connected to download neighbor " + host + ":" + port);

                while (!complete()) {
                    // ask for the neighbor's chunk ID list
                    out.writeUTF("chunkIDList"); out.flush();
                    int n = in.readInt();
                    Set<Integer> theirs = new HashSet<>();
                    for (int i = 0; i < n; i++) theirs.add(in.readInt());
                    log("received chunk ID list from download neighbor (" + n + " chunks)");

                    List<Integer> missing = new ArrayList<>();
                    for (int c : new TreeSet<>(theirs)) if (!have.contains(c)) missing.add(c);

                    if (missing.isEmpty()) { // neighbor has nothing new yet; try again shortly
                        Thread.sleep(200);
                        continue;
                    }

                    out.writeUTF("rdyD"); out.flush();
                    for (int idx : missing) {
                        log("requesting chunk " + idx + " from download neighbor");
                        out.writeInt(idx); out.flush();
                        int size = in.readInt();
                        if (size < 0) continue; // neighbor could not provide it
                        byte[] data = new byte[size];
                        in.readFully(data);
                        storeChunk(idx, data);
                        log("received chunk " + idx + " (" + size + " bytes) [" + have.size() + "/" + totalChunks + "]");
                    }
                    out.writeInt(-1); out.flush(); // end of batch
                }
                out.writeUTF("close"); out.flush();
                log("I have all " + totalChunks + " chunks; told download neighbor 'close'");
            }
        } catch (IOException | InterruptedException e) {
            log("download error: " + e.getMessage());
        }
    }

    static Socket connectWithRetry(String host, int port) throws InterruptedException {
        boolean announced = false;
        while (true) {
            try {
                return new Socket(host, port);
            } catch (IOException e) {
                if (!announced) { log("download neighbor " + host + ":" + port + " not up yet, retrying..."); announced = true; }
                Thread.sleep(500);
            }
        }
    }

    // ---------- combine chunks into the final file ----------

    static void combine() throws IOException {
        Path out = baseDir.resolve(fileName);
        try (OutputStream os = new BufferedOutputStream(Files.newOutputStream(out))) {
            for (int i = 0; i < totalChunks; i++) os.write(Files.readAllBytes(chunkDir.resolve("chunk_" + i)));
        }
        log("combined " + totalChunks + " chunks into " + out + " (" + Files.size(out) + " bytes)");
    }
}
