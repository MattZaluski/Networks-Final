import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

public class Peer {

    static final int TRACKER_PORT = 12000;
    static final int BASE_PORT = 13000;     // peer i listens on BASE_PORT + i
    static final int NUM_PEERS = 5;         // must match the Tracker (group uses 6)

    // shared between the upload and download threads (thread-safe)
    static Set<Integer> haveChunks = Collections.synchronizedSet(new TreeSet<>());
    static int totalChunks;
    static int peerId;
    static File chunkDir;
    static File summaryFile;

    //chunk formatting "protocol" chunk_0000.dat, chunk_0001.dat (same as Tracker)
    static String chunkName(int index) {
        return String.format("chunk_%04d.dat", index);
    }

    static void log(String msg) {
        System.out.println("[Peer " + peerId + "] " + msg);
    }

    public static void main(String[] args) throws Exception {

        // P1: read arguments
        // Short form:  java Peer <peerId> <fileName> <trackerHost> [downloadNeighborHost]
        // Group form:  java Peer <peerId> <fileName> <trackerHost> <trackerPort> <uploadPort> <neighborHost> <neighborPort>
        if (args.length < 3) {
            System.out.println("Usage: java Peer <peerId> <fileName> <trackerHost> [downloadNeighborHost]");
            System.out.println("   or: java Peer <peerId> <fileName> <trackerHost> <trackerPort> <uploadPort> <neighborHost> <neighborPort>");
            return;
        }
        peerId = Integer.parseInt(args[0]);
        String fileName = args[1];
        String serverName = args[2];                                  // tracker's IP

        int trackerPort;
        int myPort;
        String neighborHost;
        int downloadNeighborPort;
        if (args.length == 7) {
            // same argument order as the group's Peer_4
            trackerPort = Integer.parseInt(args[3]);
            myPort = Integer.parseInt(args[4]);
            neighborHost = args[5];
            downloadNeighborPort = Integer.parseInt(args[6]);
        } else {
            // ring: I download from the next peer, my upload neighbor is the previous peer
            trackerPort = TRACKER_PORT;
            myPort = BASE_PORT + peerId;
            neighborHost = (args.length > 3) ? args[3] : "localhost";
            downloadNeighborPort = BASE_PORT + (peerId + 1) % NUM_PEERS;
        }

        // each peer gets its own folder + summary file (so they don't clash on one machine)
        chunkDir = new File("peer" + peerId + "_chunks");
        chunkDir.mkdirs();
        summaryFile = new File("peer" + peerId + "_summary.txt");

        // P2: get my share of chunks from the tracker (stage 3 protocol)
        try (Socket clientSocket = new Socket(serverName, trackerPort);
             DataInputStream in = new DataInputStream(clientSocket.getInputStream());
             DataOutputStream out = new DataOutputStream(clientSocket.getOutputStream())) {

            // 1-2: send ready, receive ready
            out.writeUTF("rdy");
            out.flush();
            String reply = in.readUTF();
            log("From Tracker: " + reply);

            // 3: send file name (comes from the command line now)
            out.writeUTF(fileName);
            out.flush();

            // 4: read file name echo (anything else, e.g. "ERROR: File not found", means no file)
            String serverEcho = in.readUTF();
            log("From Tracker: " + serverEcho);
            if (!serverEcho.equals(fileName)) {
                log("Tracker does not have " + fileName);
                return;
            }

            // 5: ask how many chunks -> total chunks in file, and how many I'm getting
            out.writeUTF("# of chunks");
            out.flush();
            totalChunks = in.readInt();
            int myCount = in.readInt();
            log("From Tracker: total chunks = " + totalChunks + ", sending me " + myCount);

            // 6: tell tracker we're ready
            out.writeUTF("rdyD");
            out.flush();

            // 7: receive my chunks in random order, save each as its own file
            for (int i = 0; i < myCount; i++) {
                int index = in.readInt();
                int size = in.readInt();
                byte[] data = new byte[size];
                in.readFully(data);
                saveChunk(index, data);
                log("Received chunk " + index + " from Tracker (" + size + " bytes)");

                // 8: "next" = keep going, "close" after the last chunk
                if (i < myCount - 1) {
                    out.writeUTF("next");
                } else {
                    out.writeUTF("close");
                }
                out.flush();
            }
        }
        log("Got " + haveChunks.size() + " chunks from Tracker, summary in " + summaryFile.getName());

        // P3 + P4: start the two threads
        final int uploadPort = myPort;
        final String nbHost = neighborHost;
        final int nbPort = downloadNeighborPort;
        Thread upload = new Thread(() -> uploadLoop(uploadPort));
        Thread download = new Thread(() -> downloadLoop(nbHost, nbPort));
        upload.start();
        download.start();

        // P5: once I have every chunk, combine them into one file
        download.join();
        File result = new File("peer" + peerId + "_Downloaded_" + fileName);
        try (FileOutputStream fos = new FileOutputStream(result)) {
            for (int i = 0; i < totalChunks; i++) {
                fos.write(Files.readAllBytes(new File(chunkDir, chunkName(i)).toPath()));
            }
        }
        log("Download complete. Combined into " + result.getName() + " (" + result.length() + " bytes)");

        // group protocol has no final "close": keep uploading so my upload neighbor can finish
        log("Still uploading for my neighbor. Press Ctrl+C once every peer says complete.");
        upload.join();
    }

    // save a chunk to disk, add it to my set, and rewrite the summary file
    static void saveChunk(int index, byte[] data) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(new File(chunkDir, chunkName(index)))) {
            fos.write(data);
        }
        synchronized (haveChunks) {
            haveChunks.add(index);
            try (PrintWriter pw = new PrintWriter(new FileWriter(summaryFile))) {
                for (int id : haveChunks) {
                    pw.println(id);
                }
            }
        }
    }

    // safe copy of my chunk IDs (the other thread may be adding to the set)
    static List<Integer> myChunkList() {
        synchronized (haveChunks) {
            return new ArrayList<>(haveChunks);
        }
    }

    // P3: upload thread - server side, serves my upload neighbor
    // Group protocol: the neighbor opens a NEW connection for every round:
    //   rdy -> rdy, chunkIDList -> list, rdyD, then int index -> size + data ... until int -1
    static void uploadLoop(int myPort) {
        try (ServerSocket serverN = new ServerSocket(myPort)) {
            log("[UP] Listening for upload neighbor on port " + myPort);

            while (true) {
                try (Socket connectionSocket = serverN.accept();
                     DataInputStream in = new DataInputStream(connectionSocket.getInputStream());
                     DataOutputStream out = new DataOutputStream(connectionSocket.getOutputStream())) {

                    // 1-2: receive "rdy", reply "rdy"
                    String ready = in.readUTF();
                    log("[UP] Received: " + ready);
                    if (!ready.equals("rdy")) continue;
                    out.writeUTF("rdy");
                    out.flush();

                    // 3: send my chunk ID list (count, then each ID)
                    if (!in.readUTF().equals("chunkIDList")) continue;
                    log("[UP] Received request for chunk ID list");
                    List<Integer> list = myChunkList();
                    out.writeInt(list.size());
                    for (int id : list) {
                        out.writeInt(id);
                    }
                    out.flush();
                    log("[UP] Sent chunk ID list (" + list.size() + " chunks)");

                    // 4: neighbor is ready to download
                    if (!in.readUTF().equals("rdyD")) continue;
                    log("[UP] Received: rdyD");

                    // 5: each request is just an int chunk index; -1 ends this round
                    while (true) {
                        int index = in.readInt();
                        if (index == -1) break;
                        log("[UP] Received request for chunk " + index);
                        byte[] data = Files.readAllBytes(new File(chunkDir, chunkName(index)).toPath());
                        out.writeInt(data.length);
                        out.write(data);
                        out.flush();
                        log("[UP] Sent chunk " + index + " (" + data.length + " bytes)");
                    }
                    log("[UP] Neighbor finished this round");
                } catch (IOException e) {
                    // one bad round shouldn't kill the upload thread
                    log("[UP] Connection ended: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            log("[UP] Error: " + e.getMessage());
        }
    }

    // P4: download thread - client side, downloads from my download neighbor
    // Group protocol: one connection per round, end the round with int -1, then reconnect
    static void downloadLoop(String host, int port) {
        String neighbor = host + ":" + port;

        // repeat until I have all the chunks
        while (haveChunks.size() < totalChunks) {
            try (Socket s = new Socket(host, port);
                 DataInputStream in = new DataInputStream(s.getInputStream());
                 DataOutputStream out = new DataOutputStream(s.getOutputStream())) {

                // 1-2: send ready, receive ready
                out.writeUTF("rdy");
                out.flush();
                String reply = in.readUTF();
                log("[DOWN] From " + neighbor + ": " + reply);

                // 3: request the neighbor's chunk ID list
                out.writeUTF("chunkIDList");
                out.flush();
                log("[DOWN] Requested chunk ID list from " + neighbor);
                int count = in.readInt();
                List<Integer> theirList = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    theirList.add(in.readInt());
                }
                log("[DOWN] Received chunk ID list from " + neighbor + " (" + count + " chunks)");

                // 4: find the ones I'm missing
                List<Integer> missing = new ArrayList<>();
                for (int id : theirList) {
                    if (!haveChunks.contains(id)) {
                        missing.add(id);
                    }
                }
                log("[DOWN] Missing " + missing.size() + " chunks that " + neighbor + " has");

                // 5: tell neighbor we're ready to download
                out.writeUTF("rdyD");
                out.flush();

                // 6: request each missing chunk (just the int index) -> receive size -> receive chunk -> save
                for (int index : missing) {
                    out.writeInt(index);
                    out.flush();
                    log("[DOWN] Requested chunk " + index);

                    int size = in.readInt();
                    byte[] data = new byte[size];
                    in.readFully(data);
                    saveChunk(index, data);
                    log("[DOWN] Received chunk " + index + " (" + size + " bytes) - have "
                            + haveChunks.size() + "/" + totalChunks);
                }

                // 7: end this round with -1 (connection then closes)
                out.writeInt(-1);
                out.flush();
            } catch (IOException e) {
                log("[DOWN] Neighbor " + neighbor + " not reachable, retrying... (" + e.getMessage() + ")");
            }

            // still missing some? wait a bit, then reconnect for the updated list
            if (haveChunks.size() < totalChunks) {
                sleep(1000);
            }
        }
        log("[DOWN] Have all " + totalChunks + " chunks");
    }

    static void sleep(int ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            // ignore
        }
    }
}
