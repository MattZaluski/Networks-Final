import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class Tracker_4 {
    private static final int PEER_COUNT = 5;
    private static final int CHUNK_SIZE = 10 * 1024; // 10 KB

    private static synchronized void log(String message) {
        System.out.println("[Tracker] " + message);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.out.println("Usage: java Tracker_4 <port> <file-to-share>");
            System.out.println("Example: java Tracker_4 12000 sample.bin");
            return;
        }

        int port = Integer.parseInt(args[0]);
        Path sourceFile = Path.of(args[1]);
        if (!Files.isRegularFile(sourceFile)) {
            System.out.println("File not found: " + sourceFile);
            return;
        }

        long fileSize = Files.size(sourceFile);
        long chunksNeeded = (fileSize + CHUNK_SIZE - 1) / CHUNK_SIZE;
        if (chunksNeeded < 250) {
            System.out.println("Stage 4 requires at least 250 chunks of 10 KB.");
            System.out.println("This file produces only " + chunksNeeded + " chunks.");
            return;
        }
        if (chunksNeeded > Integer.MAX_VALUE) {
            System.out.println("File has too many chunks for this implementation.");
            return;
        }

        // Split the source file into separate chunk files.
        Path chunkFolder = Path.of("tracker_chunks");
        Files.createDirectories(chunkFolder);
        List<Path> chunkFiles = new ArrayList<>();
        try (InputStream source = Files.newInputStream(sourceFile)) {
            byte[] data;
            while ((data = source.readNBytes(CHUNK_SIZE)).length != 0) {
                int index = chunkFiles.size();
                Path chunkPath = chunkFolder.resolve(String.format("chunk_%05d.bin", index));
                Files.write(chunkPath, data);
                chunkFiles.add(chunkPath);
            }
        }
        int totalChunks = chunkFiles.size();
        log("Split " + sourceFile.getFileName() + " into " + totalChunks
                + " chunks (up to " + CHUNK_SIZE + " bytes each).");

        // Shuffle all chunk indexes and assign each index to exactly one of five peers.
        List<Integer> randomized = new ArrayList<>();
        for (int i = 0; i < totalChunks; i++) {
            randomized.add(i);
        }
        Collections.shuffle(randomized);

        List<List<Integer>> assignments = new ArrayList<>();
        for (int i = 0; i < PEER_COUNT; i++) {
            assignments.add(new ArrayList<>());
        }
        for (int i = 0; i < randomized.size(); i++) {
            assignments.get(i % PEER_COUNT).add(randomized.get(i));
        }
        for (List<Integer> assignment : assignments) {
            Collections.shuffle(assignment);
        }

        // Each newly connecting peer is served by a separate worker thread.
        ExecutorService workers = Executors.newFixedThreadPool(PEER_COUNT);
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            log("Listening on port " + port + " for " + PEER_COUNT + " peers.");
            for (int slot = 0; slot < PEER_COUNT; slot++) {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                int peerSlot = slot + 1;
                List<Integer> assigned = assignments.get(slot);
                log("Peer connection " + peerSlot + " accepted; allocated "
                        + assigned.size() + " chunks.");
                workers.submit(() -> servePeer(socket, sourceFile.getFileName().toString(),
                        totalChunks, assigned, chunkFiles, peerSlot));
            }
            log("Five peers accepted; no new tracker connections will be accepted.");
        } finally {
            workers.shutdown();
            workers.awaitTermination(10, TimeUnit.MINUTES);
        }
        log("Initial distribution finished.");
    }

    private static void servePeer(Socket socket, String fileName, int totalChunks,
                                  List<Integer> assigned, List<Path> chunkFiles, int slot) {
        try (socket;
             DataInputStream input = new DataInputStream(socket.getInputStream());
             DataOutputStream output = new DataOutputStream(socket.getOutputStream())) {

            // Stage 3 protocol: rdy -> rdy -> filename -> filename.
            if (!"rdy".equals(input.readUTF())) return;
            output.writeUTF("rdy");
            output.flush();

            String requestedName = input.readUTF();
            if (!fileName.equals(requestedName)) {
                output.writeUTF("ERROR: File not found: " + requestedName);
                output.flush();
                return;
            }
            output.writeUTF(fileName);
            output.flush();

            if (!"# of chunks".equals(input.readUTF())) return;
            // Stage 4 needs both the original total and this peer's allocation.
            output.writeInt(totalChunks);
            output.writeInt(assigned.size());
            output.flush();

            if (!"rdyD".equals(input.readUTF())) return;
            for (int i = 0; i < assigned.size(); i++) {
                int chunkIndex = assigned.get(i);
                byte[] data = Files.readAllBytes(chunkFiles.get(chunkIndex));
                output.writeInt(chunkIndex);
                output.writeInt(data.length);
                output.write(data);
                output.flush();
                log("Sent chunk " + chunkIndex + " to peer connection " + slot);
                if (i + 1 < assigned.size() && !"next".equals(input.readUTF())) return;
            }
            if ("close".equals(input.readUTF())) {
                log("Peer connection " + slot + " received all assigned chunks.");
            }
        } catch (IOException e) {
            log("Connection " + slot + " failed: " + e.getMessage());
        }
    }
}
