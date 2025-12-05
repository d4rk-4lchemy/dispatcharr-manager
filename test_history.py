"""
Test History Database
Stores and retrieves stream test results with historical tracking
"""
import sqlite3
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime
from contextlib import contextmanager
from collections import Counter
import json
import math
import os

logger = logging.getLogger(__name__)


class TestHistoryDB:
    """
    Database manager for storing stream test results

    Stores:
    - Channel test history (when channels were tested)
    - Stream test results (detailed metrics for each stream)
    - Test sessions (groups of tests run together)
    - URI history (previously used Dispatcharr URIs)

    Data is separated by Dispatcharr URI to support multiple instances.
    """

    def __init__(self, db_path: str = "data/dispatcharr_test_history.db"):
        """
        Initialize test history database

        Args:
            db_path: Path to SQLite database file
        """
        self.db_path = db_path
        self._init_database()

    @contextmanager
    def _get_connection(self):
        """Context manager for database connections"""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row  # Enable column access by name
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            conn.close()

    def _init_database(self):
        """Initialize database tables"""
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Test sessions table - tracks when tests were run
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS test_sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dispatcharr_uri TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    channel_count INTEGER DEFAULT 0,
                    stream_count INTEGER DEFAULT 0,
                    status TEXT DEFAULT 'running',
                    notes TEXT
                )
            """)

            # Channel test history - tracks when channels were tested
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS channel_tests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id INTEGER NOT NULL,
                    dispatcharr_uri TEXT NOT NULL,
                    channel_id INTEGER NOT NULL,
                    channel_name TEXT NOT NULL,
                    channel_number INTEGER,
                    channel_group TEXT,
                    tested_at TEXT NOT NULL,
                    stream_count INTEGER DEFAULT 0,
                    successful_streams INTEGER DEFAULT 0,
                    failed_streams INTEGER DEFAULT 0,
                    avg_score REAL,
                    best_score REAL,
                    worst_score REAL,
                    FOREIGN KEY (session_id) REFERENCES test_sessions(id)
                )
            """)

            # Stream test results - detailed metrics for each stream
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS stream_tests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel_test_id INTEGER NOT NULL,
                    session_id INTEGER NOT NULL,
                    dispatcharr_uri TEXT NOT NULL,
                    stream_id INTEGER,
                    m3u_account_id INTEGER,
                    stream_url TEXT NOT NULL,
                    host TEXT,
                    tested_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    resolution TEXT,
                    codec TEXT,
                    framerate REAL,
                    last_speed REAL,
                    avg_bitrate_kbps REAL,
                    black_screen INTEGER DEFAULT 0,
                    has_stutters INTEGER DEFAULT 0,
                    stutter_count INTEGER DEFAULT 0,
                    max_stutter_duration REAL,
                    dropped_frames INTEGER DEFAULT 0,
                    errors TEXT,
                    score REAL,
                    raw_data TEXT,
                    FOREIGN KEY (channel_test_id) REFERENCES channel_tests(id),
                    FOREIGN KEY (session_id) REFERENCES test_sessions(id)
                )
            """)

            # Ensure newer columns exist
            try:
                cursor.execute("ALTER TABLE stream_tests ADD COLUMN m3u_account_id INTEGER")
            except sqlite3.OperationalError:
                # Column already exists
                pass

            # URI history table - stores previously used Dispatcharr URIs
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS uri_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    uri TEXT NOT NULL UNIQUE,
                    username TEXT,
                    last_used TEXT NOT NULL,
                    use_count INTEGER DEFAULT 1,
                    created_at TEXT NOT NULL
                )
            """)

            # Stream mappings table - stores channel to stream mappings per account
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS stream_mappings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dispatcharr_uri TEXT NOT NULL,
                    account_id INTEGER NOT NULL,
                    account_name TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Mapping entries table - individual channel-stream mappings
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS mapping_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    mapping_id INTEGER NOT NULL,
                    channel_name TEXT NOT NULL,
                    stream_identifier TEXT NOT NULL,
                    FOREIGN KEY (mapping_id) REFERENCES stream_mappings(id) ON DELETE CASCADE
                )
            """)

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    dispatcharr_uri TEXT PRIMARY KEY,
                    concurrency INTEGER NOT NULL,
                    test_duration INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Create indexes for faster queries
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_channel_tests_uri_channel
                ON channel_tests(dispatcharr_uri, channel_id)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_channel_tests_tested_at
                ON channel_tests(tested_at DESC)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_stream_tests_url
                ON stream_tests(stream_url)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_stream_tests_channel_test
                ON stream_tests(channel_test_id)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_uri_history_last_used
                ON uri_history(last_used DESC)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_stream_mappings_uri_account
                ON stream_mappings(dispatcharr_uri, account_id)
            """)

            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_mapping_entries_mapping
                ON mapping_entries(mapping_id)
            """)

            logger.info(f"Database initialized at {self.db_path}")

    def start_test_session(self, dispatcharr_uri: str, notes: str = None) -> int:
        """
        Start a new test session

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            notes: Optional notes about this test session

        Returns:
            Session ID
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO test_sessions (dispatcharr_uri, started_at, notes)
                VALUES (?, ?, ?)
            """, (dispatcharr_uri, datetime.utcnow().isoformat(), notes))

            session_id = cursor.lastrowid
            logger.info(f"Started test session {session_id} for {dispatcharr_uri}")
            return session_id

    def complete_test_session(self, session_id: int, status: str = 'completed'):
        """
        Mark a test session as completed

        Args:
            session_id: Session ID
            status: Final status (completed, stopped, error)
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                UPDATE test_sessions
                SET completed_at = ?, status = ?,
                    channel_count = (
                        SELECT COUNT(*) FROM channel_tests
                        WHERE session_id = ?
                    ),
                    stream_count = (
                        SELECT COUNT(*) FROM stream_tests
                        WHERE session_id = ?
                    )
                WHERE id = ?
            """, (
                datetime.utcnow().isoformat(),
                status,
                session_id,
                session_id,
                session_id
            ))
            logger.info(f"Completed test session {session_id} with status {status}")

    def save_channel_test(
        self,
        session_id: int,
        dispatcharr_uri: str,
        channel_data: Dict[str, Any],
        test_results: List[Dict[str, Any]]
    ) -> int:
        """
        Save channel test results

        Args:
            session_id: Test session ID
            dispatcharr_uri: Dispatcharr instance URI
            channel_data: Channel information from Dispatcharr
            test_results: List of stream test results

        Returns:
            Channel test ID
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Calculate statistics
            stream_count = len(test_results)
            successful_streams = sum(1 for r in test_results if r.get('status') == 'ok')
            failed_streams = stream_count - successful_streams

            scores = [r.get('score', 0) for r in test_results if r.get('score', 0) > 0]
            avg_score = sum(scores) / len(scores) if scores else 0
            best_score = max(scores) if scores else 0
            worst_score = min(scores) if scores else 0

            # Get channel group name
            channel_group = None
            if channel_data.get('channel_group'):
                if isinstance(channel_data['channel_group'], dict):
                    channel_group = channel_data['channel_group'].get('name')
                else:
                    channel_group = str(channel_data['channel_group'])

            # Insert channel test record
            cursor.execute("""
                INSERT INTO channel_tests (
                    session_id, dispatcharr_uri, channel_id, channel_name,
                    channel_number, channel_group, tested_at,
                    stream_count, successful_streams, failed_streams,
                    avg_score, best_score, worst_score
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                session_id,
                dispatcharr_uri,
                channel_data.get('id'),
                channel_data.get('name'),
                channel_data.get('channel_number'),
                channel_group,
                datetime.utcnow().isoformat(),
                stream_count,
                successful_streams,
                failed_streams,
                avg_score,
                best_score,
                worst_score
            ))

            channel_test_id = cursor.lastrowid

            # Insert stream test results
            for result in test_results:
                self._save_stream_test(
                    cursor,
                    channel_test_id,
                    session_id,
                    dispatcharr_uri,
                    result
                )

            logger.info(
                f"Saved channel test {channel_test_id} for channel "
                f"'{channel_data.get('name')}' with {stream_count} streams"
            )

            return channel_test_id

    def _save_stream_test(
        self,
        cursor,
        channel_test_id: int,
        session_id: int,
        dispatcharr_uri: str,
        result: Dict[str, Any]
    ):
        """
        Save individual stream test result

        Args:
            cursor: Database cursor
            channel_test_id: Parent channel test ID
            session_id: Test session ID
            dispatcharr_uri: Dispatcharr instance URI
            result: Stream test result dictionary
        """
        # Extract stream ID if available (may be in raw_data)
        stream_id = result.get('stream_id')

        cursor.execute("""
            INSERT INTO stream_tests (
                channel_test_id, session_id, dispatcharr_uri,
                stream_id, m3u_account_id, stream_url, host, tested_at,
                status, resolution, codec, framerate,
                last_speed, avg_bitrate_kbps,
                black_screen, has_stutters, stutter_count,
                max_stutter_duration, dropped_frames,
                errors, score, raw_data
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            channel_test_id,
            session_id,
            dispatcharr_uri,
            stream_id,
            result.get('m3u_account_id'),
            result.get('url'),
            result.get('host'),
            datetime.utcnow().isoformat(),
            result.get('status'),
            result.get('resolution'),
            result.get('codec'),
            result.get('framerate'),
            result.get('last_speed'),
            result.get('avg_bitrate_kbps'),
            1 if result.get('black_screen') else 0,
            1 if result.get('has_stutters') else 0,
            result.get('stutter_count', 0),
            result.get('max_stutter_duration', 0.0),
            result.get('dropped_frames', 0),
            result.get('errors'),
            result.get('score'),
            json.dumps(result)  # Store full result as JSON
        ))

    def get_latest_channel_test(
        self,
        dispatcharr_uri: str,
        channel_id: int
    ) -> Optional[Dict[str, Any]]:
        """
        Get the most recent test for a channel

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            channel_id: Channel ID

        Returns:
            Channel test data or None
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM channel_tests
                WHERE dispatcharr_uri = ? AND channel_id = ?
                ORDER BY tested_at DESC
                LIMIT 1
            """, (dispatcharr_uri, channel_id))

            row = cursor.fetchone()
            if row:
                return dict(row)
            return None

    def get_channel_test_history(
        self,
        dispatcharr_uri: str,
        channel_id: int,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """
        Get test history for a channel

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            channel_id: Channel ID
            limit: Maximum number of records to return

        Returns:
            List of channel test records
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM channel_tests
                WHERE dispatcharr_uri = ? AND channel_id = ?
                ORDER BY tested_at DESC
                LIMIT ?
            """, (dispatcharr_uri, channel_id, limit))

            return [dict(row) for row in cursor.fetchall()]

    def get_stream_test_results(
        self,
        channel_test_id: int
    ) -> List[Dict[str, Any]]:
        """
        Get all stream test results for a channel test

        Args:
            channel_test_id: Channel test ID

        Returns:
            List of stream test results
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM stream_tests
                WHERE channel_test_id = ?
                ORDER BY score DESC
            """, (channel_test_id,))

            results = []
            for row in cursor.fetchall():
                result = dict(row)
                # Parse raw_data JSON if available
                if result.get('raw_data'):
                    try:
                        result['parsed_data'] = json.loads(result['raw_data'])
                    except:
                        pass
                results.append(result)

            return results

    def get_stream_test_history(
        self,
        dispatcharr_uri: str,
        stream_url: str,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """
        Get test history for a specific stream URL

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            stream_url: Stream URL
            limit: Maximum number of records to return

        Returns:
            List of stream test records
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT st.*, ct.channel_name, ct.channel_number
                FROM stream_tests st
                JOIN channel_tests ct ON st.channel_test_id = ct.id
                WHERE st.dispatcharr_uri = ? AND st.stream_url = ?
                ORDER BY st.tested_at DESC
                LIMIT ?
            """, (dispatcharr_uri, stream_url, limit))

            return [dict(row) for row in cursor.fetchall()]

    def get_all_channels_last_test(
        self,
        dispatcharr_uri: str
    ) -> Dict[int, Dict[str, Any]]:
        """
        Get the last test date for all channels

        Args:
            dispatcharr_uri: Dispatcharr instance URI

        Returns:
            Dictionary mapping channel_id to test data
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT
                    channel_id,
                    MAX(tested_at) as last_tested,
                    channel_name,
                    stream_count,
                    successful_streams,
                    failed_streams,
                    avg_score
                FROM channel_tests
                WHERE dispatcharr_uri = ?
                GROUP BY channel_id
            """, (dispatcharr_uri,))

            return {
                row['channel_id']: dict(row)
                for row in cursor.fetchall()
            }

    def get_session_info(self, session_id: int) -> Optional[Dict[str, Any]]:
        """
        Get information about a test session

        Args:
            session_id: Session ID

        Returns:
            Session data or None
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM test_sessions WHERE id = ?
            """, (session_id,))

            row = cursor.fetchone()
            if row:
                return dict(row)
            return None

    def get_recent_sessions(
        self,
        dispatcharr_uri: str,
        limit: int = 10
    ) -> List[Dict[str, Any]]:
        """
        Get recent test sessions

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            limit: Maximum number of sessions to return

        Returns:
            List of session records
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM test_sessions
                WHERE dispatcharr_uri = ?
                ORDER BY started_at DESC
                LIMIT ?
            """, (dispatcharr_uri, limit))

            return [dict(row) for row in cursor.fetchall()]

    def get_latest_completed_session(
        self,
        dispatcharr_uri: str
    ) -> Optional[Dict[str, Any]]:
        """
        Get the most recently completed test session

        Args:
            dispatcharr_uri: Dispatcharr instance URI

        Returns:
            Session record or None if no completed session exists
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT *
                FROM test_sessions
                WHERE dispatcharr_uri = ?
                AND completed_at IS NOT NULL
                ORDER BY completed_at DESC
                LIMIT 1
            """, (dispatcharr_uri,))

            row = cursor.fetchone()
            if row:
                return dict(row)
            return None

    def get_host_statistics_for_session(
        self,
        session_id: int
    ) -> List[Dict[str, Any]]:
        """
        Aggregate per-host/account statistics for a specific test session

        Args:
            session_id: Session ID to analyze

        Returns:
            List of statistics dictionaries
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT host, score, avg_bitrate_kbps, framerate, last_speed, m3u_account_id
                FROM stream_tests
                WHERE session_id = ?
            """, (session_id,))

            rows = cursor.fetchall()

        host_data: Dict[Any, Dict[str, Any]] = {}
        for row in rows:
            raw_host = row['host']
            account_id = row['m3u_account_id']

            if (raw_host is None or raw_host == '') and account_id is None:
                # No way to attribute this entry
                continue

            host_name = raw_host or 'Unknown host'

            if account_id is not None:
                key = ('account', account_id)
            else:
                key = ('host', host_name)

            if key not in host_data:
                host_data[key] = {
                    'scores': [],
                    'bitrates': [],
                    'framerates': [],
                    'speeds': [],
                    'stream_count': 0,
                    'host_counts': Counter(),
                    'account_id': account_id
                }

            entry = host_data[key]
            entry['stream_count'] += 1
            entry['host_counts'][host_name] += 1

            score = row['score']
            bitrate = row['avg_bitrate_kbps']
            framerate = row['framerate']
            speed = row['last_speed']

            if score is not None:
                entry['scores'].append(score)
            if bitrate is not None:
                entry['bitrates'].append(bitrate)
            if framerate is not None:
                entry['framerates'].append(round(framerate, 2))
            if speed is not None:
                entry['speeds'].append(speed)

        host_stats = []
        for entry in host_data.values():
            common_host = None
            if entry['host_counts']:
                common_host = entry['host_counts'].most_common(1)[0][0]

            host_stats.append({
                'host': common_host,
                'account_id': entry['account_id'],
                'stream_count': entry['stream_count'],
                'avg_score': self._average(entry['scores']),
                'avg_bitrate_kbps': self._average(entry['bitrates']),
                'avg_speed': self._average(entry['speeds']),
                'one_percent_low_speed': self._percentile(entry['speeds'], 0.01),
                'most_common_framerate': self._most_common(entry['framerates'])
            })

        return host_stats

    def get_session_summary(self, session_id: int) -> Dict[str, int]:
        """
        Calculate session-wide counts directly from recorded data

        Args:
            session_id: Session ID

        Returns:
            Dictionary with channel_count and stream_count
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT COUNT(DISTINCT channel_id) as channel_count
                FROM channel_tests
                WHERE session_id = ?
            """, (session_id,))
            channel_row = cursor.fetchone()

            cursor.execute("""
                SELECT COUNT(*) as stream_count
                FROM stream_tests
                WHERE session_id = ?
            """, (session_id,))
            stream_row = cursor.fetchone()

        return {
            'channel_count': channel_row['channel_count'] if channel_row else 0,
            'stream_count': stream_row['stream_count'] if stream_row else 0
        }

    def get_latest_stream_statistics(
        self,
        dispatcharr_uri: str,
        stream_account_map: Optional[Dict[str, int]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Aggregate statistics using the most recent test per stream across all sessions.

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            stream_account_map: Optional mapping of stream URLs to m3u account IDs

        Returns:
            Dictionary with host statistics and summary data
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                WITH ranked AS (
                    SELECT
                        st.*,
                        ROW_NUMBER() OVER (
                            PARTITION BY COALESCE(CAST(st.stream_id AS TEXT), st.stream_url)
                            ORDER BY datetime(st.tested_at) DESC, st.id DESC
                        ) as rn
                    FROM stream_tests st
                    WHERE st.dispatcharr_uri = ?
                )
                SELECT r.*, ct.channel_id, ct.channel_name
                FROM ranked r
                LEFT JOIN channel_tests ct ON r.channel_test_id = ct.id
                WHERE rn = 1
            """, (dispatcharr_uri,))

            rows = cursor.fetchall()

        if not rows:
            return None

        host_data: Dict[Any, Dict[str, Any]] = {}
        channel_ids = set()
        latest_timestamp = None

        for row in rows:
            if row['channel_id']:
                channel_ids.add(row['channel_id'])

            tested_at = row['tested_at']
            if tested_at:
                if not latest_timestamp or tested_at > latest_timestamp:
                    latest_timestamp = tested_at

            raw_host = row['host']
            account_id = row['m3u_account_id']
            if account_id is None and stream_account_map:
                account_id = stream_account_map.get(row['stream_url'])

            if (raw_host is None or raw_host == '') and account_id is None:
                continue

            host_name = raw_host or 'Unknown host'

            if account_id is not None:
                key = ('account', account_id)
            else:
                key = ('host', host_name)

            if key not in host_data:
                host_data[key] = {
                    'scores': [],
                    'bitrates': [],
                    'framerates': [],
                    'speeds': [],
                    'speeds_percentile': [],
                    'stream_count': 0,
                    'broken_count': 0,
                    'host_counts': Counter(),
                    'account_id': account_id
                }

            entry = host_data[key]
            entry['stream_count'] += 1
            entry['host_counts'][host_name] += 1

            status_ok = row['status'] == 'ok'
            if not status_ok:
                entry['broken_count'] += 1

            if status_ok:
                score = row['score']
                bitrate = row['avg_bitrate_kbps']
                framerate = row['framerate']
                speed = row['last_speed']

                if score is not None:
                    entry['scores'].append(score)
                if bitrate is not None:
                    entry['bitrates'].append(bitrate)
                if framerate is not None:
                    entry['framerates'].append(round(framerate, 2))
                if speed is not None:
                    entry['speeds'].append(speed)
                    if speed > 0:
                        entry['speeds_percentile'].append(speed)

        host_stats = []
        for entry in host_data.values():
            common_host = None
            if entry['host_counts']:
                common_host = entry['host_counts'].most_common(1)[0][0]

            failure_rate = None
            if entry['stream_count'] > 0:
                failure_rate = round((entry['broken_count'] / entry['stream_count']) * 100, 2)

            host_stats.append({
                'host': common_host,
                'account_id': entry['account_id'],
                'stream_count': entry['stream_count'],
                'broken_streams': entry['broken_count'],
                'failure_rate': failure_rate,
                'avg_score': self._average(entry['scores']),
                'avg_bitrate_kbps': self._average(entry['bitrates']),
                'avg_speed': self._average(entry['speeds']),
                'one_percent_low_speed': self._percentile(entry['speeds_percentile'], 0.01),
                'most_common_framerate': self._most_common(entry['framerates'])
            })

        return {
            'hosts': host_stats,
            'channel_count': len(channel_ids),
            'stream_count': len(rows),
            'last_tested_at': latest_timestamp
        }

    def get_statistics(self, dispatcharr_uri: str) -> Dict[str, Any]:
        """
        Get overall statistics for a Dispatcharr instance

        Args:
            dispatcharr_uri: Dispatcharr instance URI

        Returns:
            Statistics dictionary
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Total channels tested
            cursor.execute("""
                SELECT COUNT(DISTINCT channel_id) as total_channels_tested
                FROM channel_tests
                WHERE dispatcharr_uri = ?
            """, (dispatcharr_uri,))
            total_channels = cursor.fetchone()['total_channels_tested']

            # Total streams tested
            cursor.execute("""
                SELECT COUNT(*) as total_streams_tested
                FROM stream_tests
                WHERE dispatcharr_uri = ?
            """, (dispatcharr_uri,))
            total_streams = cursor.fetchone()['total_streams_tested']

            # Total sessions
            cursor.execute("""
                SELECT COUNT(*) as total_sessions
                FROM test_sessions
                WHERE dispatcharr_uri = ?
            """, (dispatcharr_uri,))
            total_sessions = cursor.fetchone()['total_sessions']

            # Average scores
            cursor.execute("""
                SELECT
                    AVG(score) as avg_score,
                    MIN(score) as min_score,
                    MAX(score) as max_score
                FROM stream_tests
                WHERE dispatcharr_uri = ? AND score > 0
            """, (dispatcharr_uri,))
            scores = dict(cursor.fetchone())

            # Success rate
            cursor.execute("""
                SELECT
                    COUNT(CASE WHEN status = 'ok' THEN 1 END) as successful,
                    COUNT(*) as total
                FROM stream_tests
                WHERE dispatcharr_uri = ?
            """, (dispatcharr_uri,))
            success_data = dict(cursor.fetchone())
            success_rate = (
                (success_data['successful'] / success_data['total'] * 100)
                if success_data['total'] > 0 else 0
            )

            return {
                'total_channels_tested': total_channels,
                'total_streams_tested': total_streams,
                'total_sessions': total_sessions,
                'avg_score': scores.get('avg_score', 0),
                'min_score': scores.get('min_score', 0),
                'max_score': scores.get('max_score', 0),
                'success_rate': success_rate,
                'successful_streams': success_data['successful'],
                'failed_streams': success_data['total'] - success_data['successful']
            }

    def cleanup_old_data(self, dispatcharr_uri: str, days: int = 30):
        """
        Remove test data older than specified days

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            days: Keep data newer than this many days
        """
        cutoff_date = datetime.utcnow().replace(
            hour=0, minute=0, second=0, microsecond=0
        ).isoformat()

        # Calculate cutoff (days ago)
        from datetime import timedelta
        cutoff = (datetime.utcnow() - timedelta(days=days)).isoformat()

        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Delete old stream tests
            cursor.execute("""
                DELETE FROM stream_tests
                WHERE dispatcharr_uri = ? AND tested_at < ?
            """, (dispatcharr_uri, cutoff))
            streams_deleted = cursor.rowcount

            # Delete old channel tests with no streams
            cursor.execute("""
                DELETE FROM channel_tests
                WHERE dispatcharr_uri = ? AND tested_at < ?
                AND id NOT IN (SELECT DISTINCT channel_test_id FROM stream_tests)
            """, (dispatcharr_uri, cutoff))
            channels_deleted = cursor.rowcount

            # Delete old sessions with no data
            cursor.execute("""
                DELETE FROM test_sessions
                WHERE dispatcharr_uri = ? AND started_at < ?
                AND id NOT IN (SELECT DISTINCT session_id FROM channel_tests)
            """, (dispatcharr_uri, cutoff))
            sessions_deleted = cursor.rowcount

            logger.info(
                f"Cleaned up old data: {streams_deleted} streams, "
                f"{channels_deleted} channels, {sessions_deleted} sessions"
            )

            return {
                'streams_deleted': streams_deleted,
                'channels_deleted': channels_deleted,
                'sessions_deleted': sessions_deleted
            }

    def delete_host_history(
        self,
        dispatcharr_uri: str,
        account_id: Optional[int] = None,
        host: Optional[str] = None
    ) -> Dict[str, int]:
        """
        Remove all stored test history for a specific account or host.

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            account_id: M3U account ID to delete history for
            host: Hostname to delete history for (falls back when account_id is unavailable)

        Returns:
            Dictionary with counts of deleted rows
        """
        if account_id is None and not host:
            raise ValueError("account_id or host must be provided to delete history")

        normalized_host = host.strip().lower() if isinstance(host, str) else None
        with self._get_connection() as conn:
            cursor = conn.cursor()

            conditions = []
            params = [dispatcharr_uri]

            if account_id is not None:
                conditions.append("m3u_account_id = ?")
                params.append(account_id)

            if normalized_host:
                conditions.append("(LOWER(host) = ? OR LOWER(host) LIKE ? || ':%')")
                params.extend([normalized_host, normalized_host])

            where_clause = " OR ".join(conditions)

            cursor.execute(f"""
                DELETE FROM stream_tests
                WHERE dispatcharr_uri = ?
                AND ({where_clause})
            """, params)
            streams_deleted = cursor.rowcount

            cursor.execute("""
                DELETE FROM channel_tests
                WHERE dispatcharr_uri = ?
                AND id NOT IN (
                    SELECT DISTINCT channel_test_id
                    FROM stream_tests
                    WHERE dispatcharr_uri = ?
                )
            """, (dispatcharr_uri, dispatcharr_uri))
            channels_deleted = cursor.rowcount

            cursor.execute("""
                DELETE FROM test_sessions
                WHERE dispatcharr_uri = ?
                AND id NOT IN (
                    SELECT DISTINCT session_id
                    FROM channel_tests
                    WHERE dispatcharr_uri = ?
                )
            """, (dispatcharr_uri, dispatcharr_uri))
            sessions_deleted = cursor.rowcount

            target_desc = []
            if account_id is not None:
                target_desc.append(f"account {account_id}")
            if normalized_host:
                target_desc.append(f"host {normalized_host}")

            logger.info(
                f"Deleted test history for {' and '.join(target_desc)}: "
                f"{streams_deleted} streams, {channels_deleted} channels, "
                f"{sessions_deleted} sessions"
            )

            return {
                'streams_deleted': streams_deleted,
                'channels_deleted': channels_deleted,
                'sessions_deleted': sessions_deleted
            }

    @staticmethod
    def _average(values: List[float]) -> Optional[float]:
        valid = [v for v in values if v is not None]
        if not valid:
            return None
        return round(sum(valid) / len(valid), 2)

    @staticmethod
    def _percentile(values: List[float], percentile: float) -> Optional[float]:
        valid = sorted(v for v in values if v is not None)
        if not valid:
            return None
        if len(valid) == 1:
            return round(valid[0], 2)

        index = max(0, math.floor((len(valid) - 1) * percentile))
        return round(valid[index], 2)

    @staticmethod
    def _most_common(values: List[float]) -> Optional[float]:
        valid = [v for v in values if v is not None]
        if not valid:
            return None
        counter = Counter(valid)
        most_common_value, _ = counter.most_common(1)[0]
        return most_common_value

    # URI History Management Methods

    def save_uri(self, uri: str, username: str = None):
        """
        Save or update a URI in history

        Args:
            uri: Dispatcharr URI
            username: Optional username associated with this URI
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Check if URI already exists
            cursor.execute("SELECT id, use_count FROM uri_history WHERE uri = ?", (uri,))
            existing = cursor.fetchone()

            if existing:
                # Update existing record
                cursor.execute("""
                    UPDATE uri_history
                    SET last_used = ?, use_count = use_count + 1, username = ?
                    WHERE uri = ?
                """, (datetime.utcnow().isoformat(), username, uri))
                logger.info(f"Updated URI history: {uri}")
            else:
                # Insert new record
                cursor.execute("""
                    INSERT INTO uri_history (uri, username, last_used, created_at)
                    VALUES (?, ?, ?, ?)
                """, (uri, username, datetime.utcnow().isoformat(), datetime.utcnow().isoformat()))
                logger.info(f"Added new URI to history: {uri}")

    def get_uri_history(self, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Get URI history sorted by last used

        Args:
            limit: Maximum number of URIs to return

        Returns:
            List of URI records
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT * FROM uri_history
                ORDER BY last_used DESC
                LIMIT ?
            """, (limit,))

            return [dict(row) for row in cursor.fetchall()]

    def delete_uri(self, uri: str):
        """
        Remove a URI from history

        Args:
            uri: Dispatcharr URI to remove
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM uri_history WHERE uri = ?", (uri,))
            logger.info(f"Deleted URI from history: {uri}")

    # Stream Mapping Management Methods

    def save_stream_mapping(
        self,
        dispatcharr_uri: str,
        account_id: int,
        account_name: str,
        mappings: List[Dict[str, Any]]
    ) -> int:
        """
        Save or update stream mappings for an account

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            account_id: Account ID
            account_name: Account name
            mappings: List of channel mappings with format:
                      [{"channel_name": "...", "streams": ["1.ts", "2.ts"]}]

        Returns:
            Mapping ID
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Check if mapping exists for this account
            cursor.execute("""
                SELECT id FROM stream_mappings
                WHERE dispatcharr_uri = ? AND account_id = ?
            """, (dispatcharr_uri, account_id))

            existing = cursor.fetchone()
            now = datetime.utcnow().isoformat()

            if existing:
                # Update existing mapping
                mapping_id = existing['id']
                cursor.execute("""
                    UPDATE stream_mappings
                    SET account_name = ?, updated_at = ?
                    WHERE id = ?
                """, (account_name, now, mapping_id))

                # Delete old entries
                cursor.execute("""
                    DELETE FROM mapping_entries WHERE mapping_id = ?
                """, (mapping_id,))

                logger.info(f"Updated stream mapping {mapping_id} for account {account_name}")
            else:
                # Create new mapping
                cursor.execute("""
                    INSERT INTO stream_mappings (
                        dispatcharr_uri, account_id, account_name,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?)
                """, (dispatcharr_uri, account_id, account_name, now, now))

                mapping_id = cursor.lastrowid
                logger.info(f"Created stream mapping {mapping_id} for account {account_name}")

            # Insert new mapping entries
            for mapping in mappings:
                channel_name = mapping.get('channel_name')
                streams = mapping.get('streams', [])

                for stream_id in streams:
                    cursor.execute("""
                        INSERT INTO mapping_entries (
                            mapping_id, channel_name, stream_identifier
                        ) VALUES (?, ?, ?)
                    """, (mapping_id, channel_name, stream_id))

            logger.info(
                f"Saved {sum(len(m.get('streams', [])) for m in mappings)} "
                f"stream mappings for account {account_name}"
            )

            return mapping_id

    def get_stream_mapping(
        self,
        dispatcharr_uri: str,
        account_id: int
    ) -> Optional[Dict[str, Any]]:
        """
        Get stream mappings for an account

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            account_id: Account ID

        Returns:
            Mapping data or None
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Get mapping record
            cursor.execute("""
                SELECT * FROM stream_mappings
                WHERE dispatcharr_uri = ? AND account_id = ?
            """, (dispatcharr_uri, account_id))

            mapping_row = cursor.fetchone()
            if not mapping_row:
                return None

            mapping_data = dict(mapping_row)

            # Get all entries for this mapping
            cursor.execute("""
                SELECT channel_name, stream_identifier
                FROM mapping_entries
                WHERE mapping_id = ?
                ORDER BY channel_name, stream_identifier
            """, (mapping_data['id'],))

            entries = cursor.fetchall()

            # Group by channel
            channels = {}
            for entry in entries:
                channel_name = entry['channel_name']
                stream_id = entry['stream_identifier']

                if channel_name not in channels:
                    channels[channel_name] = []
                channels[channel_name].append(stream_id)

            # Format as mappings list
            mappings = [
                {"channel_name": ch, "streams": streams}
                for ch, streams in channels.items()
            ]

            return {
                'id': mapping_data['id'],
                'account_id': mapping_data['account_id'],
                'account_name': mapping_data['account_name'],
                'created_at': mapping_data['created_at'],
                'updated_at': mapping_data['updated_at'],
                'mappings': mappings
            }

    def get_all_stream_mappings(
        self,
        dispatcharr_uri: str
    ) -> List[Dict[str, Any]]:
        """
        Get all stream mappings for a Dispatcharr instance

        Args:
            dispatcharr_uri: Dispatcharr instance URI

        Returns:
            List of mapping data
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            cursor.execute("""
                SELECT * FROM stream_mappings
                WHERE dispatcharr_uri = ?
                ORDER BY account_name
            """, (dispatcharr_uri,))

            mappings = []
            for row in cursor.fetchall():
                mapping_data = dict(row)

                # Get entries for this mapping
                cursor.execute("""
                    SELECT channel_name, stream_identifier
                    FROM mapping_entries
                    WHERE mapping_id = ?
                    ORDER BY channel_name, stream_identifier
                """, (mapping_data['id'],))

                entries = cursor.fetchall()

                # Group by channel
                channels = {}
                for entry in entries:
                    channel_name = entry['channel_name']
                    stream_id = entry['stream_identifier']

                    if channel_name not in channels:
                        channels[channel_name] = []
                    channels[channel_name].append(stream_id)

                # Format as mappings list
                mapping_list = [
                    {"channel_name": ch, "streams": streams}
                    for ch, streams in channels.items()
                ]

                mappings.append({
                    'id': mapping_data['id'],
                    'account_id': mapping_data['account_id'],
                    'account_name': mapping_data['account_name'],
                    'created_at': mapping_data['created_at'],
                    'updated_at': mapping_data['updated_at'],
                    'mappings': mapping_list
                })

            return mappings

    def delete_stream_mapping(
        self,
        dispatcharr_uri: str,
        account_id: int
    ):
        """
        Delete stream mapping for an account

        Args:
            dispatcharr_uri: Dispatcharr instance URI
            account_id: Account ID
        """
        with self._get_connection() as conn:
            cursor = conn.cursor()

            # Get mapping ID
            cursor.execute("""
                SELECT id FROM stream_mappings
                WHERE dispatcharr_uri = ? AND account_id = ?
            """, (dispatcharr_uri, account_id))

            row = cursor.fetchone()
            if row:
                mapping_id = row['id']

                # Delete entries (CASCADE should handle this, but being explicit)
                cursor.execute("""
                    DELETE FROM mapping_entries WHERE mapping_id = ?
                """, (mapping_id,))

                # Delete mapping
                cursor.execute("""
                    DELETE FROM stream_mappings WHERE id = ?
                """, (mapping_id,))

                logger.info(f"Deleted stream mapping for account {account_id}")

    def save_settings(self, dispatcharr_uri: str, concurrency: int, test_duration: int):
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO settings (dispatcharr_uri, concurrency, test_duration, updated_at)
                VALUES (?, ?, ?, datetime('now'))
                ON CONFLICT(dispatcharr_uri)
                DO UPDATE SET
                    concurrency = excluded.concurrency,
                    test_duration = excluded.test_duration,
                    updated_at = datetime('now')
            """, (dispatcharr_uri, concurrency, test_duration))
            conn.commit()

    def load_settings(self, dispatcharr_uri: str):
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT concurrency, test_duration
                FROM settings
                WHERE dispatcharr_uri = ?
            """, (dispatcharr_uri,))
            row = cursor.fetchone()
            if row:
                return {"concurrency": row["concurrency"], "test_duration": row["test_duration"]}
            return None
