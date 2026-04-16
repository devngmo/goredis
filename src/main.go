// main.go
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the application configuration
type Config struct {
	Server struct {
		Host string `yaml:"host"`
		Port int    `yaml:"port"`
	} `yaml:"server"`
	Persistence struct {
		File                 string `yaml:"file"`
		AutoSaveIntervalSecs int    `yaml:"auto_save_interval_seconds"`
	} `yaml:"persistence"`
}

// KeyValueStore represents our in-memory key-value database
type KeyValueStore struct {
	mu               sync.RWMutex
	data             map[string]string
	filePath         string
	autoSaveInterval time.Duration
	stopAutoSave     chan struct{}
}

// NewKeyValueStore creates a new store with persistence
func NewKeyValueStore(persistenceFile string, autoSaveInterval time.Duration) (*KeyValueStore, error) {
	store := &KeyValueStore{
		data:             make(map[string]string),
		filePath:         persistenceFile,
		autoSaveInterval: autoSaveInterval,
		stopAutoSave:     make(chan struct{}),
	}

	// Try to load existing data
	if err := store.load(); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to load persistence: %w", err)
	}

	// Start auto-save goroutine if interval > 0
	if autoSaveInterval > 0 {
		go store.autoSave()
	}

	return store, nil
}

// Close shuts down the store gracefully
func (s *KeyValueStore) Close() error {
	if s.stopAutoSave != nil {
		close(s.stopAutoSave)
	}
	return s.persist()
}

// Set stores a key-value pair
func (s *KeyValueStore) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Get retrieves a value by key
func (s *KeyValueStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, exists := s.data[key]
	return value, exists
}

// Delete removes a key-value pair
func (s *KeyValueStore) Delete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.data[key]; exists {
		delete(s.data, key)
		return true
	}
	return false
}

// GetAll returns all key-value pairs
func (s *KeyValueStore) GetAll() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Return a copy to avoid external modifications
	result := make(map[string]string)
	for k, v := range s.data {
		result[k] = v
	}
	return result
}

// Exists checks if a key exists
func (s *KeyValueStore) Exists(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, exists := s.data[key]
	return exists
}

// Keys returns all keys
func (s *KeyValueStore) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	return keys
}

// persist saves the current state to disk
func (s *KeyValueStore) persist() error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	data, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	// Write to temporary file first to avoid corruption
	tempFile := s.filePath + ".tmp"
	if err := os.WriteFile(tempFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write temp file: %w", err)
	}

	// Rename to actual file
	if err := os.Rename(tempFile, s.filePath); err != nil {
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	return nil
}

// load loads data from disk
func (s *KeyValueStore) load() error {
	data, err := os.ReadFile(s.filePath)
	if err != nil {
		return err
	}

	var loadedData map[string]string
	if err := json.Unmarshal(data, &loadedData); err != nil {
		return fmt.Errorf("failed to unmarshal data: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = loadedData

	return nil
}

// autoSave automatically saves the store at configured interval
func (s *KeyValueStore) autoSave() {
	ticker := time.NewTicker(s.autoSaveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := s.persist(); err != nil {
				log.Printf("Auto-save error: %v", err)
			} else {
				log.Println("Auto-save completed successfully")
			}
		case <-s.stopAutoSave:
			log.Println("Auto-save stopped")
			return
		}
	}
}

// Save manually saves the store
func (s *KeyValueStore) Save() error {
	return s.persist()
}

// API Handlers

type apiResponse struct {
	Success bool        `json:"success"`
	Message string      `json:"message,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}

func (s *KeyValueStore) setHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	var req struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		sendJSON(w, http.StatusBadRequest, apiResponse{Success: false, Message: "Invalid request body"})
		return
	}

	if req.Key == "" {
		sendJSON(w, http.StatusBadRequest, apiResponse{Success: false, Message: "Key cannot be empty"})
		return
	}

	s.Set(req.Key, req.Value)
	sendJSON(w, http.StatusOK, apiResponse{Success: true, Message: "OK"})
}

func (s *KeyValueStore) getHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		sendJSON(w, http.StatusBadRequest, apiResponse{Success: false, Message: "Key parameter required"})
		return
	}

	value, exists := s.Get(key)
	if !exists {
		sendJSON(w, http.StatusNotFound, apiResponse{Success: false, Message: "Key not found"})
		return
	}

	sendJSON(w, http.StatusOK, apiResponse{Success: true, Data: map[string]string{key: value}})
}

func (s *KeyValueStore) deleteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	var req struct {
		Key string `json:"key"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		sendJSON(w, http.StatusBadRequest, apiResponse{Success: false, Message: "Invalid request body"})
		return
	}

	if s.Delete(req.Key) {
		sendJSON(w, http.StatusOK, apiResponse{Success: true, Message: "Deleted"})
	} else {
		sendJSON(w, http.StatusNotFound, apiResponse{Success: false, Message: "Key not found"})
	}
}

func (s *KeyValueStore) getAllHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	data := s.GetAll()
	sendJSON(w, http.StatusOK, apiResponse{Success: true, Data: data})
}

func (s *KeyValueStore) existsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		sendJSON(w, http.StatusBadRequest, apiResponse{Success: false, Message: "Key parameter required"})
		return
	}

	exists := s.Exists(key)
	sendJSON(w, http.StatusOK, apiResponse{Success: true, Data: map[string]bool{"exists": exists}})
}

func (s *KeyValueStore) keysHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	keys := s.Keys()
	sendJSON(w, http.StatusOK, apiResponse{Success: true, Data: map[string][]string{"keys": keys}})
}

func (s *KeyValueStore) saveHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	if err := s.Save(); err != nil {
		sendJSON(w, http.StatusInternalServerError, apiResponse{Success: false, Message: err.Error()})
		return
	}

	sendJSON(w, http.StatusOK, apiResponse{Success: true, Message: "Data persisted successfully"})
}

func (s *KeyValueStore) configHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		sendJSON(w, http.StatusMethodNotAllowed, apiResponse{Success: false, Message: "Method not allowed"})
		return
	}

	config := map[string]interface{}{
		"persistence_file":               s.filePath,
		"auto_save_interval_seconds":     s.autoSaveInterval.Seconds(),
		"auto_save_enabled":              s.autoSaveInterval > 0,
	}
	sendJSON(w, http.StatusOK, apiResponse{Success: true, Data: config})
}

func sendJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

// loadConfig loads configuration from YAML file
func loadConfig(configPath string) (*Config, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Set defaults if not specified
	if config.Server.Host == "" {
		config.Server.Host = "localhost"
	}
	if config.Server.Port == 0 {
		config.Server.Port = 8080
	}
	if config.Persistence.File == "" {
		config.Persistence.File = "kvstore.json"
	}
	if config.Persistence.AutoSaveIntervalSecs == 0 {
		config.Persistence.AutoSaveIntervalSecs = 30
	}

	return &config, nil
}

func main() {
	// Load configuration
	config, err := loadConfig("config.yml")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Create store with persistence
	autoSaveInterval := time.Duration(config.Persistence.AutoSaveIntervalSecs) * time.Second
	store, err := NewKeyValueStore(config.Persistence.File, autoSaveInterval)
	if err != nil {
		log.Fatalf("Failed to initialize store: %v", err)
	}
	defer store.Close()

	// Setup routes
	http.HandleFunc("/set", store.setHandler)
	http.HandleFunc("/get", store.getHandler)
	http.HandleFunc("/delete", store.deleteHandler)
	http.HandleFunc("/all", store.getAllHandler)
	http.HandleFunc("/exists", store.existsHandler)
	http.HandleFunc("/keys", store.keysHandler)
	http.HandleFunc("/save", store.saveHandler)
	http.HandleFunc("/config", store.configHandler)

	// Health check
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		sendJSON(w, http.StatusOK, apiResponse{Success: true, Message: "OK"})
	})

	// Start server with configured host and port
	addr := fmt.Sprintf("%s:%d", config.Server.Host, config.Server.Port)
	fmt.Printf("Key-Value Store API running on http://%s\n", addr)
	fmt.Println("Configuration:")
	fmt.Printf("  Host: %s\n", config.Server.Host)
	fmt.Printf("  Port: %d\n", config.Server.Port)
	fmt.Printf("  Persistence File: %s\n", config.Persistence.File)
	fmt.Printf("  Auto-save Interval: %d seconds\n", config.Persistence.AutoSaveIntervalSecs)
	fmt.Println("\nEndpoints:")
	fmt.Println("  POST   /set     - Set key-value")
	fmt.Println("  GET    /get?key=xxx - Get value by key")
	fmt.Println("  DELETE /delete  - Delete key")
	fmt.Println("  GET    /all     - Get all key-values")
	fmt.Println("  GET    /exists?key=xxx - Check if key exists")
	fmt.Println("  GET    /keys    - Get all keys")
	fmt.Println("  POST   /save    - Manually persist data")
	fmt.Println("  GET    /config  - Get current configuration")
	fmt.Println("  GET    /health  - Health check")

	log.Fatal(http.ListenAndServe(addr, nil))
}