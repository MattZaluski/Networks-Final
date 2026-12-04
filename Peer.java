/**import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

public class Peer {
    final Path folder;
    final String fileName;
    final TreeSet<Integer> owned = new TreeSet<>();
    int total;
    Peer(int id, String name) throws IOException {
        folder = Paths.get("peer_" + id);
        fileName = Paths.get(name).getFileName().toString();
        Files.createDirectories(folder);
        Files.write(folder.resolve("summary.txt"), new byte[0]);
    }
    static void send(DataOutputStream out, String s) throws IOException { out.writeUTF(s); out.flush(); }
    static void expect(DataInputStream in, String s) throws IOException {
        if (!in.readUTF().equals(s)) throw new IOException("Expected " + s);
    }
    Path chunk(int id) { return folder.resolve("chunk_" + id); }
    // Synchronize access to the chunk list shared by both threads.
    synchronized void save(int id, byte[] data) throws IOException {
        if (id < 0 || id >= total) throw new IOException("Invalid chunk ID");
        Files.write(chunk(id), data);
        owned.add(id);
        List<String> lines = new ArrayList<>();
        for (int n : owned) lines.add("" + n);
        Files.write(folder.resolve("summary.txt"), lines);
        System.out.println("Received chunk " + id + " (" + owned.size() + "/" + total + ")");
    }
    synchronized List<Integer> snapshot() { return new ArrayList<>(owned); }
    synchronized boolean has(int id) { return owned.contains(id); }
    synchronized boolean complete() { return owned.size() == total; }
    static byte[] readChunk(DataInputStream in) throws IOException {
        int size = Integer.parseInt(in.readUTF());
        if (size <= 0 || size > 10240) throw new IOException("Invalid chunk size");
        byte[] data = new byte[size]; in.readFully(data); return data;
    }
    // Initial download uses the Stage 3 protocol with two chunk counts.
    void initial(String host, int port) throws IOException {
        try (Socket s = new Socket(host, port);
             DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            send(out, "rdy"); expect(in, "rdy");
            send(out, fileName); expect(in, fileName);
            send(out, "# of chunks");
            total = Integer.parseInt(in.readUTF());
            int assigned = Integer.parseInt(in.readUTF());
            send(out, "rdyD");
            for (int i = 0; i < assigned; i++) {
                int id = Integer.parseInt(in.readUTF());
                save(id, readChunk(in));
                if (i + 1 < assigned) send(out, "next");
            }
            send(out, "close");
        }
    }
    // Upload thread serves the next peer in the ring until it finishes.
    void upload(ServerSocket server) throws IOException {
        try (Socket s = server.accept();
             DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            expect(in, "rdy"); send(out, "rdy");
            while (true) {
                String command = in.readUTF();
                if (command.equals("close")) return;
                if (command.equals("chunkIDList")) {
                    List<Integer> ids = snapshot();
                    // Send list count followed by individual UTF chunk IDs.
                    send(out, "" + ids.size());
                    for (int id : ids) send(out, "" + id);
                    System.out.println("Sent chunk ID list: " + ids);
                } else if (command.equals("rdyD")) {
                    // Subsequent messages are chunk IDs or a new list request.
                } else {
                    int id = Integer.parseInt(command);
                    System.out.println("Received request for chunk " + id);
                    if (!has(id)) throw new IOException("Chunk not available: " + id);
                    byte[] data = Files.readAllBytes(chunk(id));
                    send(out, "" + data.length); out.write(data); out.flush();
                    System.out.println("Sent chunk " + id);
                }
            }
        }
    }
    // Retry while the download neighbor is still starting up.
    Socket connect(String host, int port) throws IOException, InterruptedException {
        while (true) {
            Socket s = new Socket();
            try { s.connect(new InetSocketAddress(host, port), 2000); return s; }
            catch (IOException e) { s.close(); Thread.sleep(500); }
        }
    }
    void download(String host, int port) throws IOException, InterruptedException {
        try (Socket s = connect(host, port);
             DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            send(out, "rdy"); expect(in, "rdy");
            while (!complete()) {
                send(out, "chunkIDList");
                System.out.println("Requested chunk ID list");
                int count = Integer.parseInt(in.readUTF());
                List<Integer> ids = new ArrayList<>();
                for (int i = 0; i < count; i++) ids.add(Integer.parseInt(in.readUTF()));
                System.out.println("Received chunk ID list: " + ids);
                send(out, "rdyD");
                boolean progress = false;
                for (int id : ids) {
                    if (!has(id)) {
                        System.out.println("Requesting chunk " + id);
                        send(out, "" + id); save(id, readChunk(in)); progress = true;
                    }
                }
                if (!progress) Thread.sleep(300);
            }
            send(out, "close");
        }
        // Reassemble in numerical order, not arrival order.
        try (OutputStream out = Files.newOutputStream(folder.resolve("downloaded_" + fileName))) {
            for (int i = 0; i < total; i++) Files.copy(chunk(i), out);
        }
        System.out.println("Download complete: " + folder.resolve("downloaded_" + fileName));
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            System.out.println("Usage: java Peer <id> <trackerHost> <trackerPort> <listenPort> <neighborHost> <neighborPort> <file>"); return;
        }
        Peer p = new Peer(Integer.parseInt(args[0]), args[6]);
        p.initial(args[1], Integer.parseInt(args[2]));
        try (ServerSocket server = new ServerSocket(Integer.parseInt(args[3]))) {
            Thread uploader = new Thread(() -> {
                try { p.upload(server); } catch (Exception e) { e.printStackTrace(); }
            });
            Thread downloader = new Thread(() -> {
                try { p.download(args[4], Integer.parseInt(args[5])); } catch (Exception e) { e.printStackTrace(); }
            });
            uploader.start(); downloader.start();
            // Keep uploading even after our own download completes.
            downloader.join(); uploader.join();
        }
    }
}**/

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Peer {
    final Path folder;
    final String fileName;
    final TreeSet<Integer> owned = new TreeSet<>();
    int total;

    Peer(int id, String name) throws IOException {
        folder = Paths.get("peer_" + id);
        fileName = Paths.get(name).getFileName().toString();
        Files.createDirectories(folder);
        Files.write(folder.resolve("summary.txt"), new byte[0]);
    }

    static void send(DataOutputStream out, String s) throws IOException {
        out.writeUTF(s);
        out.flush();
    }

    static void expect(DataInputStream in, String s) throws IOException {
        String response = in.readUTF();

        if (!response.equals(s)) {
            throw new IOException("Expected " + s + ", received " + response);
        }
    }

    Path chunk(int id) {
        return folder.resolve("chunk_" + id);
    }

    // Synchronize access to the chunk list shared by both threads.
    synchronized void save(int id, byte[] data) throws IOException {
        if (id < 0 || id >= total) {
            throw new IOException("Invalid chunk ID");
        }

        Files.write(chunk(id), data);
        owned.add(id);

        List<String> lines = new ArrayList<>();

        for (int n : owned) {
            lines.add("" + n);
        }

        Files.write(folder.resolve("summary.txt"), lines);

        System.out.println("Received chunk " + id +
                " (" + owned.size() + "/" + total + ")");
    }

    synchronized List<Integer> snapshot() {
        return new ArrayList<>(owned);
    }

    synchronized boolean has(int id) {
        return owned.contains(id);
    }

    synchronized boolean complete() {
        return owned.size() == total;
    }

    // Read chunk size as a binary integer to match Tracker_4.
    static byte[] readChunk(DataInputStream in) throws IOException {
        int size = in.readInt();

        if (size <= 0 || size > 10240) {
            throw new IOException("Invalid chunk size: " + size);
        }

        byte[] data = new byte[size];
        in.readFully(data);

        return data;
    }

    // Initial download uses the tracker protocol with two chunk counts.
    void initial(String host, int port) throws IOException {
        System.out.println("Connecting to tracker " + host + ":" + port);

        try (Socket s = new Socket(host, port);
             DataInputStream in =
                     new DataInputStream(s.getInputStream());
             DataOutputStream out =
                     new DataOutputStream(s.getOutputStream())) {

            s.setTcpNoDelay(true);

            send(out, "rdy");
            expect(in, "rdy");

            send(out, fileName);
            expect(in, fileName);

            send(out, "# of chunks");

            // Tracker_4 sends binary integers.
            total = in.readInt();
            int assigned = in.readInt();

            if (total < 250 || assigned < 0 || assigned > total) {
                throw new IOException("Invalid chunk counts");
            }

            System.out.println("Connected to tracker");
            System.out.println("Total chunks: " + total);
            System.out.println("Assigned chunks: " + assigned);

            send(out, "rdyD");

            for (int i = 0; i < assigned; i++) {
                int id = in.readInt();

                save(id, readChunk(in));

                if (i + 1 < assigned) {
                    send(out, "next");
                }
            }

            send(out, "close");

            System.out.println("Initial download from tracker complete");
        }
    }

    // Upload thread accepts multiple connections from the upload neighbor.
    void upload(ServerSocket server) throws IOException {
        System.out.println("Upload thread listening on port "
                + server.getLocalPort());

        while (true) {
            try (Socket s = server.accept();
                 DataInputStream in =
                         new DataInputStream(s.getInputStream());
                 DataOutputStream out =
                         new DataOutputStream(s.getOutputStream())) {

                s.setTcpNoDelay(true);

                expect(in, "rdy");
                send(out, "rdy");

                expect(in, "chunkIDList");

                List<Integer> ids = snapshot();

                // Send count followed by binary integer chunk IDs.
                out.writeInt(ids.size());

                for (int id : ids) {
                    out.writeInt(id);
                }

                out.flush();

                System.out.println("Sent chunk ID list: " + ids);

                expect(in, "rdyD");

                while (true) {
                    int id = in.readInt();

                    // -1 indicates the end of this request round.
                    if (id == -1) {
                        break;
                    }

                    System.out.println("Received request for chunk " + id);

                    if (!has(id)) {
                        throw new IOException("Chunk not available: " + id);
                    }

                    byte[] data = Files.readAllBytes(chunk(id));

                    // Send chunk size as a binary integer.
                    out.writeInt(data.length);
                    out.write(data);
                    out.flush();

                    System.out.println("Sent chunk " + id);
                }

            } catch (IOException e) {
                System.out.println("Upload connection ended: "
                        + e.getMessage());
            }
        }
    }

    // Retry while the download neighbor is still starting up.
    Socket connect(String host, int port)
            throws IOException, InterruptedException {

        while (true) {
            Socket s = new Socket();

            try {
                s.connect(new InetSocketAddress(host, port), 2000);
                s.setTcpNoDelay(true);

                return s;

            } catch (IOException e) {
                s.close();

                System.out.println("Cannot connect to neighbor "
                        + host + ":" + port + ". Retrying...");

                Thread.sleep(500);
            }
        }
    }

    // Download missing chunks from the download neighbor.
    void download(String host, int port)
            throws IOException, InterruptedException {

        while (!complete()) {

            // Open a new connection for each request round.
            try (Socket s = connect(host, port);
                 DataInputStream in =
                         new DataInputStream(s.getInputStream());
                 DataOutputStream out =
                         new DataOutputStream(s.getOutputStream())) {

                send(out, "rdy");
                expect(in, "rdy");

                send(out, "chunkIDList");

                System.out.println("Requested chunk ID list");

                // Receive chunk count and IDs as binary integers.
                int count = in.readInt();

                if (count < 0 || count > total) {
                    throw new IOException("Invalid chunk list size");
                }

                List<Integer> ids = new ArrayList<>();

                for (int i = 0; i < count; i++) {
                    int id = in.readInt();

                    if (id < 0 || id >= total) {
                        throw new IOException("Invalid chunk ID");
                    }

                    ids.add(id);
                }

                System.out.println("Received chunk ID list: " + ids);

                send(out, "rdyD");

                for (int id : ids) {
                    if (!has(id)) {
                        System.out.println("Requesting chunk " + id);

                        // Request chunk using a binary integer.
                        out.writeInt(id);
                        out.flush();

                        save(id, readChunk(in));
                    }
                }

                // End the current request round.
                out.writeInt(-1);
                out.flush();

            } catch (IOException e) {
                System.out.println("Download connection error: "
                        + e.getMessage());
            }

            if (!complete()) {
                Thread.sleep(500);
            }
        }

        // Reassemble in numerical order, not arrival order.
        try (OutputStream out = Files.newOutputStream(
                folder.resolve("downloaded_" + fileName))) {

            for (int i = 0; i < total; i++) {
                Files.copy(chunk(i), out);
            }
        }

        System.out.println("Download complete: "
                + folder.resolve("downloaded_" + fileName));

        System.out.println("Keeping upload thread running.");
        System.out.println("Press Ctrl+C after all peers finish.");
    }

    public static void main(String[] args) throws Exception {

        if (args.length != 7) {
            System.out.println("Usage: java Peer <id> <trackerHost> "
                    + "<trackerPort> <listenPort> <neighborHost> "
                    + "<neighborPort> <file>");
            return;
        }

        Peer p = new Peer(Integer.parseInt(args[0]), args[6]);

        // Download assigned chunks from the tracker.
        p.initial(args[1], Integer.parseInt(args[2]));

        try (ServerSocket server =
                     new ServerSocket(Integer.parseInt(args[3]))) {

            Thread uploader = new Thread(() -> {
                try {
                    p.upload(server);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            Thread downloader = new Thread(() -> {
                try {
                    p.download(args[4], Integer.parseInt(args[5]));
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });

            uploader.start();
            downloader.start();

            // Keep uploading even after our own download completes.
            downloader.join();
            uploader.join();
        }
    }
}
