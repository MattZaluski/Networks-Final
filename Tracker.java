import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

/**
 * Stage 4 Tracker. Splits a file into 10 KB chunk files (at least 250), shuffles the
 * chunk IDs into almost equal groups, and serves each peer from a NEW THREAD while the
 * main thread goes back to listening. Peer <-> tracker uses the Stage 3 protocol:
 *   "rdy"/"rdy", fileName/fileName, "# of chunks" -> int total, int forThisPeer,
 *   "rdyD", then per chunk: int index, int size, bytes ("next" between), then "close".
 *
 * Usage: java Tracker <port> <fileName> [numberOfPeers=5]
 */
public class Tracker {
    static final int CHUNK_SIZE = 10 * 1024;
    static final Path DIR = Path.of("tracker_chunks");
    static String fileName;
    static int total;

    static synchronized void log(String m) { System.out.println("[Tracker] " + m); }
    static Path chunk(int i) { return DIR.resolve(String.format("chunk_%05d.bin", i)); }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) { System.out.println("Usage: java Tracker <port> <fileName> [numberOfPeers=5]"); return; }
        int port = Integer.parseInt(args[0]);
        Path file = Path.of(args[1]);
        int peers = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        fileName = file.getFileName().toString();

        if (!Files.exists(file) && fileName.equals("test_file.bin")) {   // make a 3 MB test file
            byte[] r = new byte[3_000_000];
            new Random().nextBytes(r);
            Files.write(file, r);
        }

        // Split the file into separate 10 KB chunk files.
        byte[] data = Files.readAllBytes(file);
        total = (data.length + CHUNK_SIZE - 1) / CHUNK_SIZE;
        if (total < 250) { log("File makes only " + total + " chunks; need at least 250 (2.5 MB)."); return; }
        Files.createDirectories(DIR);
        for (int i = 0; i < total; i++)
            Files.write(chunk(i), Arrays.copyOfRange(data, i * CHUNK_SIZE, Math.min(data.length, (i + 1) * CHUNK_SIZE)));
        log("Split " + fileName + " into " + total + " chunks of 10 KB in " + DIR + "/");

        // Randomly deal the chunk IDs into almost equal groups, one per peer.
        List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < total; i++) ids.add(i);
        Collections.shuffle(ids);
        List<List<Integer>> groups = new ArrayList<>();
        for (int p = 0; p < peers; p++) groups.add(new ArrayList<>());
        for (int i = 0; i < total; i++) groups.get(i % peers).add(ids.get(i));

        try (ServerSocket server = new ServerSocket(port)) {
            log("Listening on port " + port + " for " + peers + " peers");
            for (int p = 0; p < peers; p++) {
                Socket s = server.accept();
                List<Integer> g = groups.get(p);
                int slot = p + 1;
                log("Peer " + slot + " connected; new thread will send it " + g.size() + " chunks");
                new Thread(() -> serve(s, g, slot)).start();   // main thread goes back to listening
            }
        }
    }

    static void serve(Socket socket, List<Integer> group, int slot) {
        try (socket; DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
            if (!in.readUTF().equals("rdy")) return;
            out.writeUTF("rdy");

            String requested = in.readUTF();
            out.writeUTF(requested.equals(fileName) ? fileName : "ERROR: File not found: " + requested);
            out.flush();
            if (!requested.equals(fileName)) return;

            if (!in.readUTF().equals("# of chunks")) return;
            out.writeInt(total);
            out.writeInt(group.size());
            out.flush();

            if (!in.readUTF().equals("rdyD")) return;
            Collections.shuffle(group);                       // send in random order
            for (int i = 0; i < group.size(); i++) {
                byte[] c = Files.readAllBytes(chunk(group.get(i)));
                out.writeInt(group.get(i));
                out.writeInt(c.length);
                out.write(c);
                out.flush();
                log("Sent chunk " + group.get(i) + " to peer " + slot);
                if (i + 1 < group.size() && !in.readUTF().equals("next")) return;
            }
            if (in.readUTF().equals("close")) log("Peer " + slot + " has all its chunks. Connection closed.");
        } catch (IOException e) {
            log("Peer " + slot + " connection failed: " + e.getMessage());
        }
    }
}
