import sqlite3
import threading
import time
from queue import Queue, Empty

# Database Engineering Guide: Production Data-Tier Connection Pool
# Demonstrates connection reuse, thread safety, and resource limits under concurrency.

class ConnectionPool:
    def __init__(self, db_path, max_connections=5):
        self.db_path = db_path
        self.max_connections = max_connections
        self.pool = Queue(maxsize=max_connections)
        self._lock = threading.Lock()
        self._created_count = 0

        # Pre-initialize connections (Warm-up phase)
        for _ in range(max_connections):
            conn = sqlite3.connect(self.db_path, check_same_thread=False)
            # Production setting: enable WAL mode for better concurrency
            conn.execute("PRAGMA journal_mode=WAL;")
            self.pool.put(conn)
            self._created_count += 1

    def get_connection(self, timeout=3.0):
        try:
            # Acquire connection with timeout to prevent thread exhaustion
            return self.pool.get(block=True, timeout=timeout)
        except Empty:
            raise TimeoutError("Database connection pool exhausted, timeout waiting for available connection.")

    def release_connection(self, conn):
        # Return connection back to pool for reuse
        self.pool.put(conn)

    def close_all(self):
        while not self.pool.empty():
            conn = self.pool.get()
            conn.close()

# Simulated workload to test production resilience
def simulate_worker(worker_id, pool):
    try:
        conn = pool.get_connection(timeout=2.0)
        cursor = conn.cursor()
        
        # Execute a lightweight read/write transaction
        cursor.execute("SELECT COUNT(*) FROM metrics;")
        count = cursor.fetchone()[0]
        
        # Simulate business logic processing time
        time.sleep(0.1)
        
        cursor.execute("INSERT INTO metrics (worker_id, timestamp) VALUES (?, ?);", (worker_id, time.time()))
        conn.commit()
        
        print(f"Worker {worker_id} successfully executed query. Total rows: {count + 1}")
        pool.release_connection(conn)
    except Exception as e:
        print(f"Worker {worker_id} failed: {e}")

if __name__ == "__main__":
    db_file = "production.db"
    
    # Setup initial database schema
    init_conn = sqlite3.connect(db_file)
    init_conn.execute("CREATE TABLE IF NOT EXISTS metrics (id INTEGER PRIMARY KEY AUTOINCREMENT, worker_id INT, timestamp REAL);")
    init_conn.commit()
    init_conn.close()

    # Instantiate pool with strict limit of 3 connections
    db_pool = ConnectionPool(db_file, max_connections=3)
    
    # Spawn 10 concurrent threads to test pool limits
    threads = []
    print("Starting concurrent worker threads against the data-tier...")
    for i in range(10):
        t = threading.Thread(target=simulate_worker, args=(i, db_pool))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    db_pool.close_all()
    print("All operations completed safely via connection pooling.")
