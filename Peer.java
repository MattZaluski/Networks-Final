import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * Stage 4 Peer. Gets its share of chunks from the tracker (Stage 3 protocol), saves each
 * chunk as a file plus a summary file (chunk_ids.txt), then runs two threads:
 *   Upload   - server for the upload neighbor (sends our ID list and chunks on request)
 *   Download - client of the download neighbor (gets its ID list, downloads missing chunks)
 * When it has every chunk it combines them into peer_N/downloaded_<fileName>.
 *
 * Peer <-> peer protocol (one connection per round):
 *   "rdy"/"rdy", "chunkIDList" -> int count + IDs, "rdyD",
 *   per missing chunk: int index -> int size, bytes; then int -1 ends the round.
 *   When finished, the peer sends "close" so its neighbor knows it is done.
 *
 * Usage: java Peer <id 1..5> <fileName>      (ring: listen 13000+id, download from 13000+next)
 *        java Peer <id> <fileName> <trackerHost> <trackerPort> <uploadPort> <neighborHost> <neighborPort>
 */
public class Peer {
    static final int CHUNK_SIZE = 10 * 1024;
    static int id, total;
    static String fileName;
    static Path folder, chunks;
    static final Set<Integer> owned = new ConcurrentSkipListSet<>();
    static volatile long lastUpload = System.currentTimeMillis();
    static volatile boolean neighborDone = false;

    public static void main(String[] a) throws Exception {
        if (a.length != 2 && a.length != 7) {
            System.out.println("Usage: java Peer <id 1..5> <fileName>\n   or: java Peer <id> <fileName> "
                    + "<trackerHost> <trackerPort> <uploadPort> <neighborHost> <neighborPort>");
            return;
        }
        id = Integer.parseInt(a[0]);
        if (a.length == 2 && (id < 1 || id > 5)) { System.out.println("Peer id must be 1..5"); return; }
        boolean custom = a.length == 7;
        String trackerHost = custom ? a[2] : "127.0.0.1", neighborHost = custom ? a[5] : "127.0.0.1";
        int trackerPort = custom ? Integer.parseInt(a[3]) : 12000;
        int uploadPort = custom ? Integer.parseInt(a[4]) : 13000 + id;
        int neighborPort = custom ? Integer.parseInt(a[6]) : 13000 + (id % 5 + 1);
        folder = Path.of("peer_" + id);
        chunks = folder.resolve("chunks");
        Files.createDirectories(chunks);

        for (int tries = 0; ; tries++) {                    // the tracker may not be up yet
            try { fromTracker(trackerHost, trackerPort, a[1]); break; }
            catch (ConnectException e) {
                if (tries == 60) { log("Tracker not reachable. Giving up."); return; }
                if (tries == 0) log("Tracker not up yet; retrying...");
                Thread.sleep(1000);
            }
        }

        Thread up = new Thread(() -> uploadLoop(uploadPort), "Upload");
        up.setDaemon(true);
        up.start();
        Thread down = new Thread(() -> downloadLoop(neighborHost, neighborPort), "Download");
        down.start();
        down.join();
        // Keep uploading until our upload neighbor is done ("close") or quiet for 15 s.
        while (!neighborDone && System.currentTimeMillis() - lastUpload < 15_000) Thread.sleep(500);
        log("Finished. Exiting.");
    }

    static synchronized void log(String m) {
        System.out.println("[Peer " + id + " " + Thread.currentThread().getName() + "] " + m);
    }

    static Path chunk(int i) { return chunks.resolve(String.format("chunk_%05d.bin", i)); }

    /** Save the chunk first, then advertise it and update the summary file. */
    static synchronized void store(int i, byte[] data) throws IOException {
        if (i < 0 || i >= total || data.length > CHUNK_SIZE) throw new IOException("Bad chunk " + i);
        Files.write(chunk(i), data);
        owned.add(i);
        StringBuilder sb = new StringBuilder();
        for (int c : owned) sb.append(c).append('\n');
        Files.writeString(folder.resolve("chunk_ids.txt"), sb);
    }

    static byte[] readChunk(DataInputStream in) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > CHUNK_SIZE) throw new IOException("Bad chunk size " + size);
        byte[] b = new byte[size];
        in.readFully(b);
        return b;
    }

    // ---------------- Peer <-> Tracker (Stage 3 protocol) ----------------
    static void fromTracker(String host, int port, String requested) throws IOException {
        try (Socket s = new Socket(host, port); DataInputStream in = new DataInputStream(s.getInputStream());
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            out.writeUTF("rdy");
            if (!in.readUTF().equals("rdy")) throw new IOException("Tracker not ready");
            out.writeUTF(requested);
            fileName = in.readUTF();
            if (!fileName.equals(requested)) throw new IOException("Tracker said: " + fileName);
            out.writeUTF("# of chunks");
            total = in.readInt();
            int mine = in.readInt();
            log("File has " + total + " chunks; tracker is sending me " + mine);
            out.writeUTF("rdyD");
            for (int i = 0; i < mine; i++) {
                int index = in.readInt();
                store(index, readChunk(in));
                log("Received chunk " + index + " from tracker [" + (i + 1) + "/" + mine + "]");
                if (i + 1 < mine) out.writeUTF("next");
            }
            out.writeUTF("close");
        }
        log("Saved " + owned.size() + " chunks and summary file " + folder.resolve("chunk_ids.txt"));
    }

    // ---------------- Upload thread: serve the upload neighbor ----------------
    static void uploadLoop(int port) {
        try (ServerSocket server = new ServerSocket(port)) {
            log("Listening for upload neighbor on port " + port);
            while (true) {
                try (Socket s = server.accept(); DataInputStream in = new DataInputStream(s.getInputStream());
                     DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
                    lastUpload = System.currentTimeMillis();
                    String first = in.readUTF();
                    if (first.equals("close")) { neighborDone = true; log("Upload neighbor is done"); continue; }
                    if (!first.equals("rdy")) continue;
                    out.writeUTF("rdy");
                    if (!in.readUTF().equals("chunkIDList")) continue;
                    log("Received request for chunk ID list");
                    List<Integer> list = new ArrayList<>(owned);
                    out.writeInt(list.size());
                    for (int c : list) out.writeInt(c);
                    out.flush();
                    log("Sent chunk ID list (" + list.size() + " IDs)");
                    if (!in.readUTF().equals("rdyD")) continue;
                    for (int c = in.readInt(); c != -1; c = in.readInt()) {
                        log("Received request for chunk " + c);
                        byte[] data = Files.readAllBytes(chunk(c));
                        out.writeInt(data.length);
                        out.write(data);
                        out.flush();
                        log("Sent chunk " + c);
                    }
                } catch (IOException e) {
                    log("Upload connection ended: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            log("Upload thread stopped: " + e.getMessage());
        }
    }

    // ---------------- Download thread: get chunks from the download neighbor ----------------
    static void downloadLoop(String host, int port) {
        int failures = 0;
        while (owned.size() < total) {
            int got = 0;
            try (Socket s = new Socket(host, port); DataInputStream in = new DataInputStream(s.getInputStream());
                 DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
                out.writeUTF("rdy");
                if (!in.readUTF().equals("rdy")) throw new IOException("Neighbor not ready");
                out.writeUTF("chunkIDList");
                log("Requested chunk ID list");
                List<Integer> missing = new ArrayList<>();
                int n = in.readInt();
                for (int i = 0; i < n; i++) {
                    int c = in.readInt();
                    if (!owned.contains(c)) missing.add(c);
                }
                log("Received chunk ID list (" + n + " IDs); missing " + missing.size());
                out.writeUTF("rdyD");
                for (int c : missing) {
                    out.writeInt(c);
                    out.flush();
                    log("Requested chunk " + c);
                    store(c, readChunk(in));
                    got++;
                    log("Received chunk " + c + " [" + owned.size() + "/" + total + "]");
                }
                out.writeInt(-1);                              // end of this round
                out.flush();
                failures = 0;
            } catch (IOException e) {
                if (failures++ % 20 == 0) log("Download neighbor " + host + ":" + port + " not reachable; retrying");
            }
            if (got == 0 && owned.size() < total) {
                try { Thread.sleep(500); } catch (InterruptedException e) { return; }
            }
        }

        // Combine all chunks, in order, into one file.
        Path result = folder.resolve("downloaded_" + fileName);
        try (OutputStream out = Files.newOutputStream(result)) {
            for (int i = 0; i < total; i++) Files.copy(chunk(i), out);
            log("COMPLETE: combined " + total + " chunks into " + result);
        } catch (IOException e) {
            log("Could not combine chunks: " + e.getMessage());
        }
        lastUpload = System.currentTimeMillis();
        try (Socket s = new Socket(host, port); DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            out.writeUTF("close");                             // tell the neighbor we are done
        } catch (IOException ignored) { }
    }
}
