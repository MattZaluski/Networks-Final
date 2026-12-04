import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

// Stage 4 peer. Speaks the same UTF messages as Raphael's tracker:
// rdy, the file name, "# of chunks", then two ints (share count and the
// file's total chunk count, either order), rdyD, chunk index, size, bytes,
// next, close. Chunk files match his layout: peer_<id>/chunks/chunk_00000.bin.
public class Peer {
    private static final int CHUNK_SIZE = 10 * 1024;
    private final int id;
    private final String trackerHost;
    private final int trackerPort;
    private final int listenPort;
    private final String downloadHost;
    private final int downloadPort;
    private final String fileName;
    private final File peerDir;
    private final TreeSet<Integer> owned = new TreeSet<>();
    private final Object ownedLock = new Object();
    private int totalChunks;
    private ServerSocket listenSocket;
    private volatile Socket uploadSocket;
    private volatile Exception downloadError;

    Peer(
        int id,
        String trackerHost,
        int trackerPort,
        int listenPort,
        String downloadHost,
        int downloadPort,
        String fileName
    ) {
        this.id = id;
        this.trackerHost = trackerHost;
        this.trackerPort = trackerPort;
        this.listenPort = listenPort;
        this.downloadHost = downloadHost;
        this.downloadPort = downloadPort;
        this.fileName = fileName;
        this.peerDir = new File("peer_" + id);
    }

    private void log(String message) {
        System.out.println("[Peer " + id + "] " + message);
    }

    private void run() throws Exception {
        File totalFile = new File(peerDir, "total.txt");
        File chunkDir = new File(peerDir, "chunks");
        if (chunkDir.isDirectory() && totalFile.isFile()) {
            totalChunks = Integer.parseInt(Files.readString(totalFile.toPath()).trim());
            loadOwnedFromDisk();
            log(
                "resuming with " + owned.size() + " local chunks, file has " +
                totalChunks
            );
        } else {
            resetDir(peerDir);
            downloadFromTracker();
            Files.writeString(totalFile.toPath(), Integer.toString(totalChunks));
            Files.writeString(
                new File(peerDir, "from_tracker.txt").toPath(),
                summaryText()
            );
            log(
                "stored " + owned.size() + " chunks from the tracker. Summary: " +
                new File(peerDir, "summary.txt").getPath()
            );
        }

        listenSocket = new ServerSocket();
        listenSocket.setReuseAddress(true);
        listenSocket.bind(new InetSocketAddress(listenPort));
        log("listening for upload neighbor on port " + listenPort);

        Thread uploadThread = new Thread(
            this::serveUploadNeighbor,
            "peer-" + id + "-upload"
        );
        Thread downloadThread = new Thread(
            this::downloadFromNeighbor,
            "peer-" + id + "-download"
        );
        uploadThread.start();
        downloadThread.start();

        downloadThread.join();
        if (downloadError != null) {
            if (uploadSocket != null) {
                uploadSocket.close();
            } else {
                listenSocket.close();
            }
            uploadThread.join();
            throw downloadError;
        }

        combine();
        log("waiting for the upload neighbor to finish");
        uploadThread.join();
        listenSocket.close();
        log("done");
    }

    // Stage 3 exchange with the tracker. Chunk index is the real chunk id,
    // not the position inside this peer's share.
    private void downloadFromTracker() throws IOException {
        try (Socket socket = new Socket(trackerHost, trackerPort)) {
            socket.setTcpNoDelay(true);
            DataInputStream input =
                new DataInputStream(socket.getInputStream());
            DataOutputStream output =
                new DataOutputStream(socket.getOutputStream());

            output.writeUTF("rdy");
            output.flush();
            if (!input.readUTF().equals("rdy")) {
                throw new IOException("tracker did not accept the connection");
            }
            log("connected to tracker " + trackerHost + ":" + trackerPort);

            output.writeUTF(fileName);
            output.flush();
            String echoed = input.readUTF();
            if (echoed.startsWith("ERROR")) {
                throw new IOException(echoed);
            }

            output.writeUTF("# of chunks");
            output.flush();
            // The tracker sends the share size and the full-file chunk count.
            // Raphael's peer needs the total before it can store a chunk.
            // Either number may arrive first; the total is the larger one
            // whenever this peer only receives a share.
            int first = input.readInt();
            int second = input.readInt();
            int assigned;
            if (first >= second) {
                totalChunks = first;
                assigned = second;
            } else {
                assigned = first;
                totalChunks = second;
            }
            log(
                "downloading " + echoed + ": " + assigned + " of " +
                totalChunks + " chunks"
            );

            output.writeUTF("rdyD");
            output.flush();
            for (int n = 0; n < assigned; n++) {
                int index = input.readInt();
                int size = input.readInt();
                byte[] data = new byte[size];
                input.readFully(data);
                saveChunk(index, data);
                log(
                    "received chunk " + index + " (" + data.length +
                    " bytes) from tracker [" + owned.size() + "]"
                );
                if (n < assigned - 1) {
                    output.writeUTF("next");
                    output.flush();
                }
            }

            output.writeUTF("close");
            output.flush();
            writeSummary();
            log("tracker download finished");
        }
    }

    private void loadOwnedFromDisk() throws IOException {
        File[] files = new File(peerDir, "chunks").listFiles();
        synchronized (ownedLock) {
            if (files != null) {
                for (File file : files) {
                    String name = file.getName();
                    if (!name.startsWith("chunk_") || !name.endsWith(".bin")) {
                        continue;
                    }
                    int index = Integer.parseInt(name.substring(6, name.length() - 4));
                    owned.add(index);
                }
            }
            writeSummary();
        }
    }

    private void serveUploadNeighbor() {
        try {
            uploadSocket = listenSocket.accept();
            uploadSocket.setTcpNoDelay(true);
            DataInputStream input =
                new DataInputStream(uploadSocket.getInputStream());
            DataOutputStream output =
                new DataOutputStream(uploadSocket.getOutputStream());
            log(
                "upload neighbor connected from " +
                uploadSocket.getRemoteSocketAddress()
            );

            if (!input.readUTF().equals("rdy")) {
                return;
            }
            output.writeUTF("rdy");
            output.flush();

            while (true) {
                String message;
                try {
                    message = input.readUTF();
                } catch (EOFException e) {
                    log("upload neighbor disconnected");
                    break;
                }

                if (message.equals("chunkIDList")) {
                    String list = chunkListString();
                    output.writeUTF(list);
                    output.flush();
                    log("sent chunk ID list: " + list);
                } else if (message.equals("rdyD")) {
                    log("received request to download chunks");
                } else {
                    int index = Integer.parseInt(message);
                    log("received request for chunk " + index);
                    byte[] data = Files.readAllBytes(chunkFile(index).toPath());
                    output.writeInt(data.length);
                    output.write(data);
                    output.flush();
                    log("sent chunk " + index + " (" + data.length + " bytes)");
                }
            }
        } catch (Exception e) {
            downloadErrorCheck(e);
        } finally {
            if (uploadSocket != null) {
                try {
                    uploadSocket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    // A socket-timeout on accept is a real failure. A socket close after this
    // peer is already finished is just the process shutting down.
    private void downloadErrorCheck(Exception e) {
        if (haveAll()) {
            log("upload neighbor disconnected");
            return;
        }
        e.printStackTrace();
    }

    private void downloadFromNeighbor() {
        Socket socket = null;
        try {
            socket = connectWithRetry();
            socket.setTcpNoDelay(true);
            DataInputStream input =
                new DataInputStream(socket.getInputStream());
            DataOutputStream output =
                new DataOutputStream(socket.getOutputStream());

            output.writeUTF("rdy");
            output.flush();
            if (!input.readUTF().equals("rdy")) {
                throw new IOException("download neighbor rejected the connection");
            }
            log(
                "connected to download neighbor " + downloadHost + ":" +
                downloadPort
            );

            while (!haveAll()) {
                output.writeUTF("chunkIDList");
                output.flush();
                log("requested chunk ID list");
                String list = input.readUTF();
                log("received chunk ID list: " + list);

                List<Integer> missing = missingFrom(list);
                if (missing.isEmpty()) {
                    Thread.sleep(200);
                    continue;
                }

                output.writeUTF("rdyD");
                output.flush();
                for (int index : missing) {
                    if (alreadyOwned(index)) {
                        continue;
                    }
                    output.writeUTF(Integer.toString(index));
                    output.flush();
                    log("requested chunk " + index);
                    int size = input.readInt();
                    byte[] data = new byte[size];
                    input.readFully(data);
                    saveChunk(index, data);
                    log(
                        "received chunk " + index + " (" + data.length +
                        " bytes) [" + owned.size() + "/" + totalChunks + "]"
                    );
                }
            }
            log("all file chunks downloaded");
        } catch (Exception e) {
            downloadError = e;
            e.printStackTrace();
        } finally {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private Socket connectWithRetry() throws IOException, InterruptedException {
        long deadline = System.currentTimeMillis() + 600_000;
        log(
            "connecting to download neighbor " + downloadHost + ":" +
            downloadPort
        );
        while (System.currentTimeMillis() < deadline) {
            Socket socket = new Socket();
            try {
                socket.connect(new InetSocketAddress(downloadHost, downloadPort), 1000);
                return socket;
            } catch (IOException e) {
                socket.close();
                Thread.sleep(500);
            }
        }
        throw new IOException(
            "could not connect to download neighbor " + downloadHost + ":" +
            downloadPort
        );
    }

    private void saveChunk(int index, byte[] data) throws IOException {
        synchronized (ownedLock) {
            if (index < 0 || index >= totalChunks || data.length > CHUNK_SIZE) {
                throw new IOException("Invalid chunk index or size: " + index);
            }
            if (owned.contains(index)) {
                return;
            }
            // Advertise the chunk only after its bytes are on disk.
            chunkFile(index).getParentFile().mkdirs();
            try (FileOutputStream out = new FileOutputStream(chunkFile(index))) {
                out.write(data);
            }
            owned.add(index);
            writeSummary();
        }
    }

    private void writeSummary() throws IOException {
        Files.writeString(new File(peerDir, "summary.txt").toPath(), summaryText());
    }

    private String summaryText() {
        StringBuilder text = new StringBuilder();
        for (int chunkId : owned) {
            text.append(chunkId).append('\n');
        }
        return text.toString();
    }

    private String chunkListString() {
        synchronized (ownedLock) {
            StringBuilder text = new StringBuilder();
            for (int chunkId : owned) {
                if (text.length() > 0) {
                    text.append(',');
                }
                text.append(chunkId);
            }
            return text.toString();
        }
    }

    private List<Integer> missingFrom(String list) {
        List<Integer> missing = new ArrayList<>();
        if (list == null || list.isEmpty()) {
            return missing;
        }
        synchronized (ownedLock) {
            for (String part : list.split("[,\\s]+")) {
                if (part.isEmpty()) {
                    continue;
                }
                int chunkId = Integer.parseInt(part.trim());
                if (!owned.contains(chunkId)) {
                    missing.add(chunkId);
                }
            }
        }
        return missing;
    }

    private boolean alreadyOwned(int index) {
        synchronized (ownedLock) {
            return owned.contains(index);
        }
    }

    private boolean haveAll() {
        synchronized (ownedLock) {
            return totalChunks > 0 && owned.size() == totalChunks;
        }
    }

    private File chunkFile(int index) {
        return new File(peerDir, String.format("chunks/chunk_%05d.bin", index));
    }

    private void combine() throws IOException {
        File completed = new File(peerDir, fileName);
        try (BufferedOutputStream out = new BufferedOutputStream(
            new FileOutputStream(completed)
        )) {
            for (int i = 0; i < totalChunks; i++) {
                File chunk = chunkFile(i);
                if (!chunk.isFile()) {
                    throw new IOException("missing chunk " + i);
                }
                try (FileInputStream in = new FileInputStream(chunk)) {
                    in.transferTo(out);
                }
            }
        }
        log(
            "combined " + totalChunks + " chunks into " +
            completed.getAbsolutePath() + " (" + completed.length() + " bytes)"
        );
    }

    private static void resetDir(File dir) {
        if (dir.exists()) {
            File[] files = dir.listFiles();
            if (files != null) {
                for (File file : files) {
                    if (file.isDirectory()) {
                        resetDir(file);
                    }
                    file.delete();
                }
            }
        }
        dir.mkdirs();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            System.out.println(
                "Usage: java Peer <id> <trackerHost> <trackerPort> " +
                "<listenPort> <downloadHost> <downloadPort> <fileName>"
            );
            System.out.println(
                "Raphael's tracker uses port 12000 and sample.bin."
            );
            System.out.println(
                "Lyon downloads from Zion. Everyone listens on port 1300:"
            );
            System.out.println(
                "  java Peer 2 10.203.1.247 12000 1300 10.203.28.135 1300 sample.bin"
            );
            return;
        }

        Peer peer = new Peer(
            Integer.parseInt(args[0]),
            args[1],
            Integer.parseInt(args[2]),
            Integer.parseInt(args[3]),
            args[4],
            Integer.parseInt(args[5]),
            new File(args[6]).getName()
        );
        peer.run();
    }
}
