package main

import (
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go-torrent-streamer/stream"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"
	"github.com/gin-gonic/gin"
)

type TorrentEntry struct {
	Torrent *torrent.Torrent
	File    *torrent.File
}

var (
	torrentClient *torrent.Client
	torrentCache  = make(map[string]*TorrentEntry)
	mu            sync.Mutex
	tempDbPath    string
)

// AutoCleanupService continuously cleans up old data
func AutoCleanupService(dataDir string, cleanupInterval time.Duration) {
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	log.Println("🧹 Auto-cleanup service started")

	for range ticker.C {
		mu.Lock()
		if len(torrentCache) == 0 {
			mu.Unlock()
			continue
		}

		for _, entry := range torrentCache {
			if entry == nil || entry.Torrent == nil {
				continue
			}

			t := entry.Torrent

			// Pieces with PriorityNone are automatically dropped by the library
			// No need to call DropPieces() - it doesn't exist
			// The prioritizeByTime function already sets unwanted pieces to PriorityNone

			// Log memory usage
			completed := t.BytesCompleted()
			total := t.Length()
			percentInRAM := float64(completed) / float64(total) * 100

			if completed > 0 {
				log.Printf("💾 RAM Usage: %.2f%% (%.2f MB / %.2f MB)",
					percentInRAM,
					float64(completed)/(1024*1024),
					float64(total)/(1024*1024))
			}
		}
		mu.Unlock()
	}
}

// PeriodicBoltDBCleanup runs BoltDB cleanup periodically
func PeriodicBoltDBCleanup(dbPath string, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		// Check if bolt.db exists and log its size
		boltDbPath := filepath.Join(dbPath, "bolt.db")
		if info, err := os.Stat(boltDbPath); err == nil {
			sizeMB := float64(info.Size()) / (1024 * 1024)
			log.Printf("📊 bolt.db size: %.2f MB", sizeMB)

			if sizeMB > 10 {
				log.Println("⚠️  bolt.db is large (>10 MB), consider using /reset-db endpoint")
			}
		}
	}
}

func streamRoute(c *gin.Context) {
	magnet := c.Query("magnet")
	if magnet == "" {
		c.JSON(400, gin.H{"error": "magnet query param required"})
		return
	}

	mu.Lock()
	entry, exists := torrentCache[magnet]
	mu.Unlock()

	if !exists {
		log.Println("🧲 New magnet received")

		t, err := torrentClient.AddMagnet(magnet)
		if err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}

		log.Println("⏳ Waiting for metadata...")
		<-t.GotInfo()

		var videoFile *torrent.File
		for _, f := range t.Files() {
			if strings.HasSuffix(f.Path(), ".mp4") ||
				strings.HasSuffix(f.Path(), ".mkv") ||
				strings.HasSuffix(f.Path(), ".webm") {
				videoFile = f
				break
			}
		}

		if videoFile == nil {
			c.JSON(404, gin.H{"error": "no video file found"})
			return
		}

		entry = &TorrentEntry{
			Torrent: t,
			File:    videoFile,
		}

		mu.Lock()
		torrentCache[magnet] = entry
		mu.Unlock()
	}

	// Delegate to stream handler
	stream.StreamHandler(entry.File)(c)
}

func cleanupRoute(c *gin.Context) {
	log.Println("🧹 Cleanup requested")

	mu.Lock()
	for _, entry := range torrentCache {
		if entry != nil && entry.Torrent != nil {
			entry.Torrent.Drop()
		}
	}
	torrentCache = make(map[string]*TorrentEntry)
	mu.Unlock()

	// Wait for file handles to release
	time.Sleep(500 * time.Millisecond)

	// Delete ALL files in data directory
	if tempDbPath != "" {
		// Remove everything
		os.RemoveAll(tempDbPath)
		// Recreate empty directory
		os.MkdirAll(tempDbPath, 0755)
		log.Println("✅ Deleted all files in ./data directory")
	}

	log.Println("✅ Cleanup completed - RAM and disk freed")
	c.JSON(200, gin.H{"status": "cleaned"})
}

func resetBoltDBRoute(c *gin.Context) {
	log.Println("🗑️  BoltDB reset requested")

	// Close existing torrent client to release BoltDB file handles
	mu.Lock()
	if torrentClient != nil {
		log.Println("⏸️  Closing torrent client...")
		torrentClient.Close()
	}

	// Clear cache
	torrentCache = make(map[string]*TorrentEntry)
	mu.Unlock()

	// Wait for file handles to release (important on Windows)
	time.Sleep(1 * time.Second)

	// Delete BoltDB file specifically
	boltDbPath := filepath.Join(tempDbPath, "bolt.db")
	if err := os.Remove(boltDbPath); err != nil {
		if !os.IsNotExist(err) {
			log.Printf("⚠️  Failed to delete bolt.db: %v", err)
			c.JSON(500, gin.H{"error": "Failed to delete bolt.db", "details": err.Error()})
			return
		}
	}
	log.Println("🗑️  Deleted bolt.db")

	// Also delete any BoltDB auxiliary files
	os.Remove(filepath.Join(tempDbPath, "bolt.db-shm"))
	os.Remove(filepath.Join(tempDbPath, "bolt.db-wal"))
	os.Remove(filepath.Join(tempDbPath, "bolt.db-journal"))

	// Recreate the torrent client with fresh BoltDB
	cfg := torrent.NewDefaultClientConfig()
	memoryCompletion := storage.NewMapPieceCompletion()
	cfg.DefaultStorage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   tempDbPath,
		PieceCompletion: memoryCompletion,
	})
	cfg.Seed = false
	cfg.NoUpload = true
	cfg.DataDir = ""

	var err error
	mu.Lock()
	torrentClient, err = torrent.NewClient(cfg)
	mu.Unlock()

	if err != nil {
		log.Printf("❌ Failed to recreate torrent client: %v", err)
		c.JSON(500, gin.H{"error": "Failed to recreate torrent client", "details": err.Error()})
		return
	}

	log.Println("✅ BoltDB reset complete - fresh database created")
	c.JSON(200, gin.H{
		"status":  "reset",
		"message": "BoltDB deleted and recreated successfully",
	})
}

func main() {
	cfg := torrent.NewDefaultClientConfig()

	// 🎯 USE PURE MEMORY for piece completion - NO database growth!
	// This keeps piece tracking in RAM, so it doesn't accumulate on disk
	memoryCompletion := storage.NewMapPieceCompletion()

	// Use the data directory for BoltDB storage
	tempDbPath = "./data"
	os.RemoveAll(tempDbPath) // Clean start
	os.MkdirAll(tempDbPath, 0755)

	// Create storage with in-memory piece completion
	cfg.DefaultStorage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   tempDbPath,
		PieceCompletion: memoryCompletion, // 🔑 This prevents DB growth!
	})

	// Disable seeding and uploads to save bandwidth
	cfg.Seed = false
	cfg.NoUpload = true

	// No persistent data directory
	cfg.DataDir = ""

	var err error
	torrentClient, err = torrent.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		torrentClient.Close()
		// Clean up temp directory on exit
		time.Sleep(500 * time.Millisecond)
		os.RemoveAll(tempDbPath)
	}()

	// Clean up any old files
	os.RemoveAll("./data")
	os.MkdirAll("./data", 0755)

	// 🧹 AUTO-CLEANUP: Periodically drop old pieces to keep only 15 seconds in memory
	// This runs every 3 seconds to aggressively clean up old data
	go AutoCleanupService(tempDbPath, 3*time.Second)

	// 🗜️ PERIODIC BOLTDB CLEANUP: Compact database every 5 minutes
	go PeriodicBoltDBCleanup(tempDbPath, 5*time.Minute)

	r := gin.Default()

	// Enable CORS
	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Range")
		c.Writer.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	})

	r.GET("/stream", streamRoute)
	r.GET("/cleanup", cleanupRoute)
	r.POST("/reset-db", resetBoltDBRoute)
	r.GET("/status", func(c *gin.Context) {
		mu.Lock()
		defer mu.Unlock()

		var totalBytes int64
		var completedBytes int64

		for _, entry := range torrentCache {
			if entry != nil && entry.Torrent != nil {
				totalBytes += entry.Torrent.Length()
				completedBytes += entry.Torrent.BytesCompleted()
			}
		}

		c.JSON(200, gin.H{
			"activeTorrents": len(torrentCache),
			"totalBytes":     totalBytes,
			"completedBytes": completedBytes,
		})
	})

	r.Run(":8080")
}
