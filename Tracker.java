import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Tracker {
    static final int SIZE = 10240, PEERS = 5;
    static final Path folder = Paths.get("tracker_chunks");
    static void send(DataOutputStream out, String s) throws IOException {
        out.writeUTF(s); out.flush();
    }
    static void expect(DataInputStream in, String s) throws IOException {
        if (!in.readUTF().equals(s)) throw new IOException("Expected " + s);
    }
    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            System.out.println("Usage: java Tracker <port> <file>"); return;
        }
        int port = Integer.parseInt(args[0]);
        Path file = Paths.get(args[1]);
        String name = file.getFileName().toString();
        // Split the original file into separate 10 KB files.
        Files.createDirectories(folder);
        List<Integer> ids = new ArrayList<>();
        try (InputStream input = Files.newInputStream(file)) {
            byte[] data;
            while ((data = input.readNBytes(SIZE)).length > 0) {
                int id = ids.size();
                Files.write(folder.resolve("chunk_" + id), data);
                ids.add(id);
            }
        }
        int total = ids.size();
        if (total < 250) throw new IOException("Need at least 250 chunks");
        // Shuffle once, then divide into disjoint, nearly equal groups.
        Collections.shuffle(ids);
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("Tracker ready on " + port + "; total chunks: " + total);
            for (int i = 0; i < PEERS; i++) {
                Socket socket = server.accept();
                List<Integer> assigned = new ArrayList<>(ids.subList(i * total / PEERS, (i + 1) * total / PEERS));
                // Main thread returns to accept while worker sends chunks.
                new Thread(() -> serve(socket, name, total, assigned)).start();
            }
        }
    }
    static void serve(Socket socket, String name, int total, List<Integer> assigned) {
        try (Socket s = socket;
             DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            expect(in, "rdy"); send(out, "rdy");
            String requested = in.readUTF();
            if (!name.equals(requested)) { send(out, "ERROR: file not found"); return; }
            send(out, name);
            expect(in, "# of chunks");
            // Stage 4 extension: send total count followed by assigned count.
            send(out, "" + total); send(out, "" + assigned.size());
            expect(in, "rdyD");
            for (int i = 0; i < assigned.size(); i++) {
                int id = assigned.get(i);
                byte[] data = Files.readAllBytes(folder.resolve("chunk_" + id));
                send(out, "" + id); send(out, "" + data.length);
                out.write(data); out.flush();
                System.out.println("Sent chunk " + id + " to " + s.getRemoteSocketAddress());
                if (i + 1 < assigned.size()) expect(in, "next");
            }
            expect(in, "close");
        } catch (IOException e) { System.err.println("Tracker worker: " + e); }
    }
}
