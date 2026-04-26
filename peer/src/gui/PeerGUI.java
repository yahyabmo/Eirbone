package gui;

import config.Config;
import files.FileInfo;
import files.FileManager;
import files.FileState;
import files.DownloadManager;
import handler.CommandHandler;
import logger.Logger;
import peer.PeerManager;
import tracker.TrackerClient;

import javax.swing.*;
import javax.swing.border.*;
import javax.swing.table.*;
import java.awt.*;
import java.awt.event.*;
import java.io.File;
import java.nio.file.*;
import java.security.NoSuchAlgorithmException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;

/**
 * PeerGUI — Swing interface for the Eirbone P2P client.
 *
 * Drop this file into src/gui/ and add the following line to Main.java:
 *   SwingUtilities.invokeLater(() -> new PeerGUI(tracker, peers, fileManager, downloadManager, commandHandler).show());
 *
 * Requires the rest of the project to compile (FileManager, PeerManager, etc.).
 */
public class PeerGUI {

    // ── Palette ──────────────────────────────────────────────────────────────
    private static final Color BG          = new Color(0x1C1C1C);
    private static final Color BG_PANEL    = new Color(0x2A2A2A);
    private static final Color BG_TABLE    = new Color(0x232323);
    private static final Color BG_ROW_ALT  = new Color(0x292929);
    private static final Color BG_SEL      = new Color(0x3A5F8A);
    private static final Color FG          = new Color(0xE8E8E8);
    private static final Color FG_DIM      = new Color(0x999999);
    private static final Color FG_HEADER   = new Color(0xCCCCCC);
    private static final Color BORDER      = new Color(0x404040);
    private static final Color ACCENT      = new Color(0x5B8FD4);
    private static final Color BTN_BG      = new Color(0x363636);
    private static final Color BTN_HOVER   = new Color(0x444444);
    private static final Color STATUS_SEED = new Color(0x4CAF82);
    private static final Color STATUS_LEECH= new Color(0xE8A838);

    // ── Dependencies ─────────────────────────────────────────────────────────
    private final TrackerClient   tracker;
    private final PeerManager     peers;
    private final FileManager     fileManager;
    private final DownloadManager downloadManager;
    private final CommandHandler  commandHandler;

    // ── Swing components ─────────────────────────────────────────────────────
    private JFrame        frame;
    private DefaultTableModel filesModel;
    private JTable        filesTable;
    private JLabel        updateLabel;
    private JPanel        resultsPanel;
    private DefaultTableModel resultsModel;
    private JTable        resultsTable;
    private JTextArea     logArea;
    private JScrollPane   logScroll;

    private final SimpleDateFormat SDF = new SimpleDateFormat("M/d/yyyy, h:mm:ss a");
    private Timer refreshTimer;

    // ── Constructor ──────────────────────────────────────────────────────────
    public PeerGUI(TrackerClient tracker,
                   PeerManager peers,
                   FileManager fileManager,
                   DownloadManager downloadManager,
                   CommandHandler commandHandler) {
        this.tracker         = tracker;
        this.peers           = peers;
        this.fileManager     = fileManager;
        this.downloadManager = downloadManager;
        this.commandHandler  = commandHandler;
    }

    // ── Public entry point ───────────────────────────────────────────────────
    public void show() {
        try {
            UIManager.setLookAndFeel(UIManager.getCrossPlatformLookAndFeelClassName());
        } catch (Exception ignored) {}

        buildUI();
        frame.setVisible(true);
        startRefreshTimer();
    }

    // ── UI construction ──────────────────────────────────────────────────────
    private void buildUI() {
        frame = new JFrame("peerapp");
        frame.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        frame.setBackground(BG);
        frame.setMinimumSize(new Dimension(560, 420));

        JPanel root = new JPanel();
        root.setLayout(new BoxLayout(root, BoxLayout.Y_AXIS));
        root.setBackground(BG);
        root.setBorder(BorderFactory.createEmptyBorder(24, 28, 20, 28));

        // ── Title ─────────────────────────────────────────────────────────
        JLabel title = new JLabel("Peer2Peer File Sharing Application", SwingConstants.CENTER);
        title.setFont(new Font("SansSerif", Font.BOLD, 22));
        title.setForeground(FG);
        title.setAlignmentX(Component.CENTER_ALIGNMENT);
        title.setBorder(BorderFactory.createEmptyBorder(0, 0, 18, 0));
        root.add(title);

        // ── Files table ───────────────────────────────────────────────────
        String[] fileCols = {"File Name", "Download Percentage (%)", "Connected Peers", "Status"};
        filesModel = new DefaultTableModel(fileCols, 0) {
            @Override public boolean isCellEditable(int r, int c) { return false; }
        };
        filesTable = buildStyledTable(filesModel);
        // Column widths
        setColWidths(filesTable, new int[]{120, 160, 120, 100});

        JScrollPane filesScroll = styledScrollPane(filesTable);
        filesScroll.setPreferredSize(new Dimension(0, 100));
        filesScroll.setMaximumSize(new Dimension(Integer.MAX_VALUE, 130));
        filesScroll.setAlignmentX(Component.CENTER_ALIGNMENT);
        root.add(filesScroll);
        root.add(Box.createVerticalStrut(8));

        // ── Update label ──────────────────────────────────────────────────
        updateLabel = new JLabel("Updating every 1 seconds.", SwingConstants.CENTER);
        updateLabel.setFont(new Font("SansSerif", Font.PLAIN, 11));
        updateLabel.setForeground(FG_DIM);
        updateLabel.setAlignmentX(Component.CENTER_ALIGNMENT);
        root.add(updateLabel);
        root.add(Box.createVerticalStrut(14));

        // ── Buttons ───────────────────────────────────────────────────────
        JPanel btnPanel = new JPanel(new FlowLayout(FlowLayout.CENTER, 12, 0));
        btnPanel.setBackground(BG);
        btnPanel.setAlignmentX(Component.CENTER_ALIGNMENT);

        JButton uploadBtn = makeButton("Upload Files");
        JButton searchBtn = makeButton("Search File to Download");

        uploadBtn.addActionListener(e -> onUpload());
        searchBtn.addActionListener(e -> onSearch());

        btnPanel.add(uploadBtn);
        btnPanel.add(searchBtn);
        root.add(btnPanel);
        root.add(Box.createVerticalStrut(16));

        // ── Search results (hidden by default) ────────────────────────────
        resultsPanel = buildResultsPanel();
        resultsPanel.setVisible(false);
        resultsPanel.setAlignmentX(Component.CENTER_ALIGNMENT);
        root.add(resultsPanel);
        root.add(Box.createVerticalStrut(8));

        // ── Log area ──────────────────────────────────────────────────────
        logArea = new JTextArea(4, 0);
        logArea.setEditable(false);
        logArea.setBackground(BG_PANEL);
        logArea.setForeground(FG_DIM);
        logArea.setFont(new Font("Monospaced", Font.PLAIN, 11));
        logArea.setBorder(BorderFactory.createEmptyBorder(4, 6, 4, 6));
        logArea.setLineWrap(true);
        logArea.setWrapStyleWord(true);

        logScroll = new JScrollPane(logArea);
        logScroll.setBorder(BorderFactory.createLineBorder(BORDER));
        logScroll.setBackground(BG_PANEL);
        logScroll.getViewport().setBackground(BG_PANEL);
        logScroll.setAlignmentX(Component.CENTER_ALIGNMENT);
        logScroll.setMaximumSize(new Dimension(Integer.MAX_VALUE, 90));
        root.add(logScroll);

        frame.setContentPane(root);
        frame.pack();
        frame.setSize(640, 560);
        frame.setLocationRelativeTo(null);
    }

    // ── Results panel ─────────────────────────────────────────────────────────
    private JPanel buildResultsPanel() {
        JPanel panel = new JPanel();
        panel.setLayout(new BoxLayout(panel, BoxLayout.Y_AXIS));
        panel.setBackground(BG);
        panel.setMaximumSize(new Dimension(Integer.MAX_VALUE, 200));

        JLabel hint = new JLabel("Files found · Click on a file to download", SwingConstants.CENTER);
        hint.setFont(new Font("SansSerif", Font.PLAIN, 11));
        hint.setForeground(FG_DIM);
        hint.setAlignmentX(Component.CENTER_ALIGNMENT);
        hint.setBorder(BorderFactory.createEmptyBorder(0, 0, 6, 0));
        panel.add(hint);

        String[] cols = {"File Name", "File Size", "File Hash"};
        resultsModel = new DefaultTableModel(cols, 0) {
            @Override public boolean isCellEditable(int r, int c) { return false; }
        };
        resultsTable = buildStyledTable(resultsModel);
        setColWidths(resultsTable, new int[]{120, 100, 280});

        // Click-to-download
        resultsTable.addMouseListener(new MouseAdapter() {
            @Override public void mouseClicked(MouseEvent e) {
                int row = resultsTable.getSelectedRow();
                if (row < 0) return;
                String name = (String) resultsModel.getValueAt(row, 0);
                String hash = (String) resultsModel.getValueAt(row, 2);
                onDownloadSelected(name, hash);
            }
        });

        JScrollPane scroll = styledScrollPane(resultsTable);
        scroll.setPreferredSize(new Dimension(0, 110));
        scroll.setMaximumSize(new Dimension(Integer.MAX_VALUE, 130));
        scroll.setAlignmentX(Component.CENTER_ALIGNMENT);
        panel.add(scroll);
        return panel;
    }

    // ── Button factory ────────────────────────────────────────────────────────
    private JButton makeButton(String text) {
        JButton btn = new JButton(text) {
            @Override protected void paintComponent(Graphics g) {
                Graphics2D g2 = (Graphics2D) g.create();
                g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
                Color bg = getModel().isRollover() ? BTN_HOVER : BTN_BG;
                g2.setColor(bg);
                g2.fillRoundRect(0, 0, getWidth(), getHeight(), 6, 6);
                g2.setColor(BORDER);
                g2.drawRoundRect(0, 0, getWidth()-1, getHeight()-1, 6, 6);
                g2.dispose();
                super.paintComponent(g);
            }
        };
        btn.setFont(new Font("SansSerif", Font.PLAIN, 12));
        btn.setForeground(FG);
        btn.setContentAreaFilled(false);
        btn.setBorderPainted(false);
        btn.setFocusPainted(false);
        btn.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
        btn.setMargin(new Insets(6, 16, 6, 16));
        return btn;
    }

    // ── Table builder ─────────────────────────────────────────────────────────
    private JTable buildStyledTable(DefaultTableModel model) {
        JTable table = new JTable(model);
        table.setBackground(BG_TABLE);
        table.setForeground(FG);
        table.setGridColor(BORDER);
        table.setRowHeight(26);
        table.setFont(new Font("SansSerif", Font.PLAIN, 12));
        table.setSelectionBackground(BG_SEL);
        table.setSelectionForeground(Color.WHITE);
        table.setShowHorizontalLines(true);
        table.setShowVerticalLines(true);
        table.setIntercellSpacing(new Dimension(0, 0));

        // Header
        JTableHeader header = table.getTableHeader();
        header.setBackground(BG_PANEL);
        header.setForeground(FG_HEADER);
        header.setFont(new Font("SansSerif", Font.BOLD, 12));
        header.setBorder(BorderFactory.createMatteBorder(0, 0, 1, 0, BORDER));
        ((DefaultTableCellRenderer) header.getDefaultRenderer()).setHorizontalAlignment(SwingConstants.CENTER);

        // Alternating row renderer
        table.setDefaultRenderer(Object.class, new DefaultTableCellRenderer() {
            @Override
            public Component getTableCellRendererComponent(JTable t, Object val,
                    boolean sel, boolean focus, int row, int col) {
                super.getTableCellRendererComponent(t, val, sel, focus, row, col);
                setHorizontalAlignment(SwingConstants.CENTER);
                setBorder(BorderFactory.createEmptyBorder(0, 6, 0, 6));

                if (!sel) {
                    setBackground(row % 2 == 0 ? BG_TABLE : BG_ROW_ALT);
                    setForeground(FG);
                } else {
                    setBackground(BG_SEL);
                    setForeground(Color.WHITE);
                }

                // Colorize Status column in filesTable
                if (t == filesTable && col == 3 && val != null) {
                    String s = val.toString();
                    if (s.equalsIgnoreCase("Seeding"))  setForeground(STATUS_SEED);
                    if (s.equalsIgnoreCase("Leeching")) setForeground(STATUS_LEECH);
                }
                return this;
            }
        });

        return table;
    }

    private JScrollPane styledScrollPane(JTable table) {
        JScrollPane sp = new JScrollPane(table);
        sp.setBorder(BorderFactory.createLineBorder(BORDER));
        sp.setBackground(BG_TABLE);
        sp.getViewport().setBackground(BG_TABLE);
        sp.getVerticalScrollBar().setBackground(BG_PANEL);
        sp.getHorizontalScrollBar().setBackground(BG_PANEL);
        return sp;
    }

    private void setColWidths(JTable table, int[] widths) {
        TableColumnModel cm = table.getColumnModel();
        for (int i = 0; i < widths.length && i < cm.getColumnCount(); i++) {
            cm.getColumn(i).setPreferredWidth(widths[i]);
        }
    }

    // ── Refresh timer ─────────────────────────────────────────────────────────
    private void startRefreshTimer() {
        int intervalSec = Config.get().getUpdateInterval(); // default 5
        // For display we always poll every 1 second for responsiveness
        refreshTimer = new Timer("gui-refresh", true);
        refreshTimer.scheduleAtFixedRate(new TimerTask() {
            @Override public void run() {
                SwingUtilities.invokeLater(() -> refreshFilesTable());
            }
        }, 0, 1000);
    }

    // ── Refresh files table ───────────────────────────────────────────────────
    private void refreshFilesTable() {
        filesModel.setRowCount(0);

        List<FileInfo> all = fileManager.getAllFiles();
        int totalConnected = peers.connectedCount(); // see note below

        for (FileInfo fi : all) {
            String name   = fi.getFilename();
            int    pct    = downloadManager.progressPercent(fi.getKey());
            String status = (fi.getState() == FileState.SEED) ? "Seeding" : "Leeching";
            filesModel.addRow(new Object[]{name, pct, totalConnected, status});
        }

        String now = SDF.format(new Date());
        updateLabel.setText("Updating every 1 seconds. Last updated: " + now);
    }

    // ── Upload action ─────────────────────────────────────────────────────────
    private void onUpload() {
        JFileChooser fc = new JFileChooser();
        fc.setMultiSelectionEnabled(true);
        fc.setDialogTitle("Select files to share");
        int res = fc.showOpenDialog(frame);
        if (res != JFileChooser.APPROVE_OPTION) return;

        File[] selected = fc.getSelectedFiles();
        for (File f : selected) {
            try {
                Path src  = f.toPath();
                Path dest = fileManager.getSharedDir().resolve(f.getName());
                if (!src.equals(dest)) Files.copy(src, dest, StandardCopyOption.REPLACE_EXISTING);
                FileInfo fi = fileManager.registerSharedFile(dest);
                appendLog("Shared: " + fi.getFilename() + " [" + fi.getKey() + "]");
                // Announce to tracker
                commandHandler.handleUpdate("");
            } catch (Exception ex) {
                appendLog("Upload error: " + ex.getMessage());
            }
        }
    }

    // ── Search action ─────────────────────────────────────────────────────────
    private void onSearch() {
        String input = JOptionPane.showInputDialog(frame,
            "Enter filename to search:", "Search File", JOptionPane.PLAIN_MESSAGE);
        if (input == null || input.trim().isEmpty()) return;

        resultsModel.setRowCount(0);
        resultsPanel.setVisible(false);

        new SwingWorker<List<FileInfo>, Void>() {
            @Override protected List<FileInfo> doInBackground() throws Exception {
                return tracker.look("filename=" + input.trim(), fileManager.getDownloadsDir());
            }
            @Override protected void done() {
                try {
                    List<FileInfo> results = get();
                    if (results.isEmpty()) {
                        appendLog("No results for: " + input.trim());
                        return;
                    }
                    for (FileInfo fi : results) {
                        resultsModel.addRow(new Object[]{
                            fi.getFilename(), fi.getLength(), fi.getKey()
                        });
                    }
                    resultsPanel.setVisible(true);
                    frame.revalidate();
                    frame.repaint();
                } catch (Exception ex) {
                    appendLog("Search error: " + ex.getMessage());
                }
            }
        }.execute();
    }

    // ── Download selected result ───────────────────────────────────────────────
    private void onDownloadSelected(String name, String hash) {
        appendLog("Starting download: " + name);
        new SwingWorker<Void, Void>() {
            @Override protected Void doInBackground() throws Exception {
                commandHandler.handleDownload("download " + name);
                return null;
            }
            @Override protected void done() {
                try { get(); }
                catch (Exception ex) { appendLog("Download error: " + ex.getMessage()); }
            }
        }.execute();
    }

    // ── Log helper ────────────────────────────────────────────────────────────
    public void appendLog(String msg) {
        SwingUtilities.invokeLater(() -> {
            logArea.append(msg + "\n");
            logArea.setCaretPosition(logArea.getDocument().getLength());
        });
        Logger.log("[GUI] " + msg);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // NOTE: PeerManager must expose `connectedCount()`.
    // If it doesn't exist yet, add this to PeerManager.java:
    //
    //   public int connectedCount() { return connectedPeers.size(); }
    //
    // where `connectedPeers` is your map/set of active sessions.
    // ─────────────────────────────────────────────────────────────────────────

    // ── Static factory for easy wiring in Main.java ───────────────────────────
    /**
     * Call this from Main.java inside SwingUtilities.invokeLater():
     *
     *   PeerGUI gui = PeerGUI.launch(tracker, peers, fileManager, downloadManager, commandHandler);
     *
     * The GUI will redirect Logger output so messages appear in the log panel.
     */
    public static PeerGUI launch(TrackerClient tracker,
                                  PeerManager peers,
                                  FileManager fileManager,
                                  DownloadManager downloadManager,
                                  CommandHandler commandHandler) {
        PeerGUI gui = new PeerGUI(tracker, peers, fileManager, downloadManager, commandHandler);
        SwingUtilities.invokeLater(gui::show);
        return gui;
    }
}
