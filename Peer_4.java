import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListSet;

public class Peer_4 {
    private static final int CHUNK_SIZE = 10 * 1024;
    private static final int RETRY_DELAY_MS = 500;

    private final int peerId;
    private final Path peerFolder;
    private final Path chunkFolder;
    private final ConcurrentSkipListSet<Integer> owned = new ConcurrentSkipListSet<>();
    private String fileName;
    private int totalChunks;

    private Peer_4(int peerId) throws IOException {
        this.peerId = peerId;
        this.peerFolder = Path.of("peer_" + peerId);
        this.chunkFolder = peerFolder.resolve("chunks");
        Files.createDirectories(chunkFolder);
    }

    private synchronized void log(String message) {
        System.out.println("[Peer " + peerId + "] " + message);
    }

    private Path chunkFile(int index) {
        return chunkFolder.resolve(String.format("chunk_%05d.bin", index));
    }

    private synchronized void storeChunk(int index, byte[] data) throws IOException {
        if (index < 0 || index >= totalChunks || data.length > CHUNK_SIZE) {
            throw new IOException("Invalid chunk index or size: " + index);
        }
        // Only advertise a chunk after its data has been saved.
        Files.write(chunkFile(index), data);
        owned.add(index);
        List<String> ids = new ArrayList<>();
        for (int id : owned) {
            ids.add(Integer.toString(id));
        }
        Files.writeString(peerFolder.resolve("chunk_ids.txt"),
                String.join(System.lineSeparator(), ids) + System.lineSeparator());
    }

    private void downloadInitialChunks(String trackerHost, int trackerPort,
                                       String requestedFileName) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(trackerHost, trackerPort), 5000);
            socket.setTcpNoDelay(true);
            try (DataInputStream input = new DataInputStream(socket.getInputStream());
                 DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {

                output.writeUTF("rdy");
                output.flush();
                if (!"rdy".equals(input.readUTF())) throw new IOException("Tracker not ready");

                output.writeUTF(requestedFileName);
                output.flush();
                fileName = input.readUTF();
                if (!fileName.equals(requestedFileName)) {
                    throw new IOException("Tracker response: " + fileName);
                }

                output.writeUTF("# of chunks");
                output.flush();
                totalChunks = input.readInt();
                int assignedCount = input.readInt();
                if (totalChunks < 250 || assignedCount < 0 || assignedCount > totalChunks) {
                    throw new IOException("Invalid chunk counts from tracker");
                }
                log("Tracker has " + totalChunks + " chunks; receiving "
                        + assignedCount + " initial chunks.");

                output.writeUTF("rdyD");
                output.flush();
                for (int i = 0; i < assignedCount; i++) {
                    int index = input.readInt();
                    int size = input.readInt();
                    if (size < 0 || size > CHUNK_SIZE) {
                        throw new IOException("Invalid chunk size: " + size);
                    }
                    byte[] data = new byte[size];
                    input.readFully(data);
                    storeChunk(index, data);
                    log("Received chunk " + index + " from tracker (" + size + " bytes)");

                    if (i + 1 < assignedCount) {
                        output.writeUTF("next");
                        output.flush();
                    }
                }
                output.writeUTF("close");
                output.flush();
            }
        }
        log("Saved initial chunk list to " + peerFolder.resolve("chunk_ids.txt"));
    }

    // Upload side: act as a server for the previous peer in the ring.
    private void uploadLoop(int listenPort) {
        try (ServerSocket server = new ServerSocket(listenPort)) {
            log("Upload thread listening on port " + listenPort);
            while (true) {
                Socket connection = server.accept();
                connection.setTcpNoDelay(true);
                serveUploadConnection(connection);
            }
        } catch (IOException e) {
            log("Upload thread stopped: " + e.getMessage());
        }
    }

    private void serveUploadConnection(Socket socket) {
        try (socket;
             DataInputStream input = new DataInputStream(socket.getInputStream());
             DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {

            if (!"rdy".equals(input.readUTF())) return;
            output.writeUTF("rdy");
            output.flush();

            if (!"chunkIDList".equals(input.readUTF())) return;
            List<Integer> snapshot = new ArrayList<>(owned);
            output.writeInt(snapshot.size());
            for (int id : snapshot) {
                output.writeInt(id);
            }
            output.flush();
            log("Sent chunk ID list (" + snapshot.size() + " IDs)");

            if (!"rdyD".equals(input.readUTF())) return;
            while (true) {
                int requestedIndex = input.readInt();
                if (requestedIndex == -1) break; // End of this request round.
                log("Received request for chunk " + requestedIndex);
                if (!owned.contains(requestedIndex)) {
                    throw new IOException("Chunk not available: " + requestedIndex);
                }
                byte[] data = Files.readAllBytes(chunkFile(requestedIndex));
                output.writeInt(data.length);
                output.write(data);
                output.flush();
                log("Sent chunk " + requestedIndex + " (" + data.length + " bytes)");
            }
        } catch (IOException e) {
            log("Upload connection ended: " + e.getMessage());
        }
    }

    // Download side: act as a client of the next peer in the ring.
    private void downloadLoop(String neighborHost, int neighborPort) {
        int failures = 0;
        while (owned.size() < totalChunks) {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(neighborHost, neighborPort), 2000);
                socket.setTcpNoDelay(true);
                failures = 0;
                try (DataInputStream input = new DataInputStream(socket.getInputStream());
                     DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {

                    output.writeUTF("rdy");
                    output.flush();
                    if (!"rdy".equals(input.readUTF())) throw new IOException("Neighbor not ready");

                    output.writeUTF("chunkIDList");
                    output.flush();
                    int count = input.readInt();
                    if (count < 0 || count > totalChunks) {
                        throw new IOException("Invalid chunk ID list length");
                    }
                    List<Integer> missingFromNeighbor = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        int id = input.readInt();
                        if (id < 0 || id >= totalChunks) {
                            throw new IOException("Invalid chunk ID " + id);
                        }
                        if (!owned.contains(id)) missingFromNeighbor.add(id);
                    }
                    log("Received chunk ID list (" + count + " IDs); requesting "
                            + missingFromNeighbor.size() + " missing chunks");

                    output.writeUTF("rdyD");
                    output.flush();
                    for (int id : missingFromNeighbor) {
                        output.writeInt(id);
                        output.flush();
                        log("Requested chunk " + id + " from neighbor");
                        int size = input.readInt();
                        if (size < 0 || size > CHUNK_SIZE) {
                            throw new IOException("Invalid chunk size " + size);
                        }
                        byte[] data = new byte[size];
                        input.readFully(data);
                        storeChunk(id, data);
                        log("Received chunk " + id + " from neighbor (" + size + " bytes)");
                    }
                    output.writeInt(-1); // End this round, then refresh the ID list.
                    output.flush();
                }
            } catch (IOException e) {
                failures++;
                if (failures == 1 || failures % 20 == 0) {
                    log("Cannot reach download neighbor " + neighborHost + ":"
                            + neighborPort + " (retrying): " + e.getMessage());
                }
            }
            if (owned.size() < totalChunks) {
                try {
                    Thread.sleep(RETRY_DELAY_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        try {
            reassemble();
        } catch (IOException e) {
            log("Cannot reconstruct file: " + e.getMessage());
        }
    }

    private void reassemble() throws IOException {
        Path result = peerFolder.resolve("downloaded_" + fileName);
        try (OutputStream output = Files.newOutputStream(result)) {
            for (int i = 0; i < totalChunks; i++) {
                if (!owned.contains(i)) throw new IOException("Missing chunk " + i);
                Files.copy(chunkFile(i), output);
            }
        }
        log("COMPLETE: Reassembled " + totalChunks + " chunks into " + result);
        log("Keeping upload thread running so other peers can finish. Stop after all five complete (Ctrl+C).");
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 && args.length != 7) {
            System.out.println("Usage (one laptop): java Peer_4 <peer-id 1..5> <filename>");
            System.out.println("Example: java Peer_4 1 sample.bin");
            System.out.println("Usage (custom network): java Peer_4 <id> <filename> <tracker-host>"
                    + " <tracker-port> <upload-port> <download-neighbor-host> <download-neighbor-port>");
            return;
        }

        int id = Integer.parseInt(args[0]);
        if (id < 1 || id > 5) {
            System.out.println("Peer ID must be between 1 and 5.");
            return;
        }
        String fileName = args[1];
        String trackerHost = args.length == 7 ? args[2] : "127.0.0.1";
        int trackerPort = args.length == 7 ? Integer.parseInt(args[3]) : 12000;
        int uploadPort = args.length == 7 ? Integer.parseInt(args[4]) : 13000 + id;
        String neighborHost = args.length == 7 ? args[5] : "127.0.0.1";
        int nextId = id == 5 ? 1 : id + 1;
        int neighborPort = args.length == 7 ? Integer.parseInt(args[6]) : 13000 + nextId;

        Peer_4 peer = new Peer_4(id);
        peer.downloadInitialChunks(trackerHost, trackerPort, fileName);

        Thread uploadThread = new Thread(() -> peer.uploadLoop(uploadPort), "upload-" + id);
        Thread downloadThread = new Thread(() -> peer.downloadLoop(neighborHost, neighborPort), "download-" + id);
        uploadThread.start();
        downloadThread.start();
    }
}
