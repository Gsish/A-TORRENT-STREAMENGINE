package stream

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/gin-gonic/gin"
)

func cle() {
	for {
		time.Sleep(20 * time.Second)
		tempDbPath := "./data"
		os.RemoveAll(tempDbPath)
	}
}

func prioritizeByTime(file *torrent.File, startTimeSec float64) {
	t := file.Torrent()
	info := t.Info()
	if info == nil {
		return
	}

	log.Println("data clean up----------------------------------------------")

	startByte := int64(startTimeSec * BitrateBytesPerSec)
	windowBytes := int64(WindowSeconds * BitrateBytesPerSec)

	pieceLen := info.PieceLength
	fileOffset := file.Offset()

	startPiece := (fileOffset + startByte) / pieceLen
	endPiece := (fileOffset + startByte + windowBytes) / pieceLen

	// 🔐 Clamp to valid bounds
	maxPiece := int64(t.NumPieces() - 1)
	if startPiece < 0 {
		startPiece = 0
	}
	if endPiece > maxPiece {
		endPiece = maxPiece
	}

	// Clear priorities
	for i := 0; i < t.NumPieces(); i++ {
		t.Piece(i).SetPriority(torrent.PiecePriorityNone)
	}

	// Apply priority safely
	for i := startPiece; i <= endPiece; i++ {
		t.Piece(int(i)).SetPriority(torrent.PiecePriorityNow)
	}
}

func cleanupTorrent(t *torrent.Torrent, hash string) {
	// Stop torrent activity
	t.Drop()

	// Delete downloaded data
	path := filepath.Join("./data", hash)
	_ = os.RemoveAll(path)

	log.Println("🧹 cleaned torrent data:", hash)
}

func StreamHandler(file *torrent.File) gin.HandlerFunc {
	return func(c *gin.Context) {

		rangeHeader := c.GetHeader("Range")

		var start int64 = 0
		if rangeHeader != "" {
			// Example: "bytes=12345-"
			fmt.Sscanf(rangeHeader, "bytes=%d-", &start)
		}
		tempDbPath := "./data"
		os.RemoveAll(tempDbPath)
		log.Println("data clean up----------------------------------------------")

		// Convert byte → time (approx) for prioritization
		startTime := float64(start) / BitrateBytesPerSec
		prioritizeByTime(file, startTime)

		reader := file.NewReader()
		_, _ = reader.Seek(start, io.SeekStart)
		defer reader.Close()

		c.Writer.Header().Set("Accept-Ranges", "bytes")

		http.ServeContent(
			c.Writer,
			c.Request,
			file.Path(),
			time.Now(),
			reader,
		)
	}
}
