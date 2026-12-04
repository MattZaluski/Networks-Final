import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;

import java.util.Collections;
import java.util.List;

import java.util.ArrayList;

public class Tracker {

    static int PORT = 12000;
    static int CHUNK_SIZE= 10 * 1024;
    static int MIN_CHUNKS = 250;
    static int NUM_PEERS = 6;   // group uses 6 peers
    static String CHUNK_DIR = "tracker_chunks";


    //chunk formatting "protocol" chunk_0000.dat, chunk_0001.dat
    static String chunkName(int index) {
        return String.format("chunk_%04d.dat", index);
    }

    public static void main(String[] args) throws Exception {


                // T1: split the file into 10KB chunk files
        // accepts "java Tracker <fileName>" or the group's "java Tracker <port> <fileName>"
        if (args.length < 1) {
            System.out.println("Usage: java Tracker [port] <fileName>");
            return;
        }
        if (args.length >= 2) {
            PORT = Integer.parseInt(args[0]);
        }
        String fileName = args[args.length - 1];
        File file = new File(fileName);
        if (!file.exists() || !file.isFile()) {
            System.out.println("File not found: " + fileName);
            return;
        }

        byte[] fileBytes = Files.readAllBytes(file.toPath());
        int numChunks = (fileBytes.length + CHUNK_SIZE - 1) / CHUNK_SIZE;
        if (numChunks < MIN_CHUNKS) {
            System.out.println("File too small: " + numChunks
                    + " chunks (need at least " + MIN_CHUNKS + ")");
            return;
        }

        File chunkDir = new File(CHUNK_DIR);
        chunkDir.mkdirs();
        for (int i = 0; i < numChunks; i++) {
            int start = i * CHUNK_SIZE;
            int size = Math.min(CHUNK_SIZE, fileBytes.length - start);
            try (FileOutputStream fos =
                     new FileOutputStream(new File(chunkDir, chunkName(i)))) {
                fos.write(fileBytes, start, size);
            }
        }
        System.out.println("Split " + fileName + " into " + numChunks
                + " chunks in " + CHUNK_DIR + "/");


                // T2: shuffle chunk IDs and deal them into NUM_PEERS groups
        List<Integer> allIds = new ArrayList<>();
        for (int i = 0; i < numChunks; i++) {
            allIds.add(i);
        }
        Collections.shuffle(allIds);

        List<List<Integer>> groups = new ArrayList<>();
        for (int p = 0; p < NUM_PEERS; p++) {
            groups.add(new ArrayList<>());
        }
        for (int i = 0; i < allIds.size(); i++) {
            groups.get(i % NUM_PEERS).add(allIds.get(i));
        }
        for (int p = 0; p < NUM_PEERS; p++) {
            System.out.println("Peer " + p + " will get " + groups.get(p).size() + " chunks");
        }

                // T3: accept peers, one new thread per peer
        int port = PORT;
        try (ServerSocket serverN = new ServerSocket(port)) {
            System.out.println("The tracker is ready to receive on port " + port);

            int nextPeer = 0;
            while (true) {
                Socket connectionSocket = serverN.accept();

                if (nextPeer >= NUM_PEERS) {
                    System.out.println("Already served " + NUM_PEERS + " peers, rejecting connection");
                    connectionSocket.close();
                    continue;
                }

                int peerNum = nextPeer;
                nextPeer++;
                System.out.println("Peer " + peerNum + " connected from "
                        + connectionSocket.getInetAddress());

                PeerHandler handler = new PeerHandler(connectionSocket, peerNum,
                        groups.get(peerNum), numChunks, file.getName());
                                new Thread(handler).start();
            }   // closes while
        }       // closes try
    }           // closes main

    // T4: what each peer's thread does (stage 3 steps 1-8)
    static class PeerHandler implements Runnable {
        private final Socket socket;
        private final int peerNum;
        private final List<Integer> myChunks;
        private final int totalChunks;
        private final String fileName;

        PeerHandler(Socket socket, int peerNum, List<Integer> myChunks,
                    int totalChunks, String fileName) {
            this.socket = socket;
            this.peerNum = peerNum;
            this.myChunks = myChunks;
            this.totalChunks = totalChunks;
            this.fileName = fileName;
        }

        private void log(String msg) {
            System.out.println("[Peer " + peerNum + "] " + msg);
        }

        @Override
        public void run() {
            try (Socket connectionSocket = socket;
                 DataInputStream in = new DataInputStream(connectionSocket.getInputStream());
                 DataOutputStream out = new DataOutputStream(connectionSocket.getOutputStream())) {

                // 1-2: receive "rdy", reply "rdy"
                String ready = in.readUTF();
                log("Received: " + ready);
                if (!ready.equals("rdy")) return;
                out.writeUTF("rdy");
                out.flush();

                // 3: receive file name
                String requestedName = in.readUTF();
                log("File Requested: " + requestedName);

                if (!requestedName.equals(fileName)) {
                    log("File not found: " + requestedName);
                    out.writeUTF("ERROR: File not found: " + requestedName);
                    out.flush();
                    return;
                }

                // 4: send file name back
                out.writeUTF(fileName);
                out.flush();

                // 5: receive chunk request, reply with TOTAL chunks and THIS peer's count
                String chunkReq = in.readUTF();
                log("Received: " + chunkReq);
                out.writeInt(totalChunks);
                out.writeInt(myChunks.size());
                out.flush();
                log("Total chunks: " + totalChunks + ", sending this peer " + myChunks.size());

                // 6: wait for peer's "rdyD"
                String rdyD = in.readUTF();
                log("Received: " + rdyD);

                // 7: send this peer's chunks in random order
                List<Integer> order = new ArrayList<>(myChunks);
                Collections.shuffle(order);

                for (int index : order) {
                    File chunkFile = new File(CHUNK_DIR, chunkName(index));
                    byte[] data = Files.readAllBytes(chunkFile.toPath());

                    out.writeInt(index);
                    out.writeInt(data.length);
                    out.write(data);
                    out.flush();
                    log("Sent chunk " + index + " (" + data.length + " bytes)");

                    // 8: "close" means peer is done, "next" = keep going
                    String reply = in.readUTF();
                    if (reply.equals("close")) {
                        log("Received: close");
                        break;
                    }
                }
                log("Done");
            } catch (IOException e) {
                // if a peer disconnects, print the error; other threads keep running
                log("Connection error: " + e.getMessage());
            }
        }   
    }       

}           
