"""
Dispatcharr Manager Web Application
Flask-based web interface for managing Dispatcharr channels
WITH PERSISTENT BACKGROUND TASK EXECUTION AND TEST HISTORY
"""
from flask import Flask, render_template, request, jsonify, session, Response
from flask_socketio import SocketIO, emit
import asyncio
import logging
from functools import wraps
import sys
from datetime import timedelta, datetime
import threading
from queue import Queue
from collections import deque
import time
import uuid
import os

from dispatcharr_service import DispatcharrService
from dispatcharr_client import AuthenticationError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['SECRET_KEY'] = os.getenv('FLASK_SECRET_KEY') if os.getenv('FLASK_SECRET_KEY') else str(uuid.uuid4().hex)
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(hours=24)
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_NAME'] = 'dispatcharr_session'
app.config['JSON_AS_ASCII'] = False  # Allow unicode in JSON responses
socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    async_mode='threading',
    manage_session=True,  # Enable session management
    cookie='dispatcharr_session'  # Use custom cookie name
)

# Store service instances per session
services = {}

# Track active processing tasks (persistent)
# Structure: {task_id: {session_id, status, thread, stop_requested, output_buffer, start_time, end_time}}
background_tasks = {}

# Maximum output buffer size per task
MAX_OUTPUT_LINES = 1000


class TaskOutputBuffer:
    """Thread-safe circular buffer for task output"""

    def __init__(self, maxlen=MAX_OUTPUT_LINES):
        self.buffer = deque(maxlen=maxlen)
        self.lock = threading.Lock()

    def append(self, message):
        """Add message to buffer"""
        with self.lock:
            self.buffer.append({
                'timestamp': time.time(),
                'message': message
            })

    def get_all(self):
        """Get all messages"""
        with self.lock:
            return list(self.buffer)

    def get_since(self, timestamp):
        """Get messages since timestamp"""
        with self.lock:
            return [msg for msg in self.buffer if msg['timestamp'] > timestamp]


def login_required(f):
    """Decorator to require login for routes"""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if 'authenticated' not in session or not session['authenticated']:
            return jsonify({'error': 'Not authenticated'}), 401
        return f(*args, **kwargs)
    return decorated_function


def get_service():
    session_id = session.get('session_id')
    if not session_id:
        return None

    if session_id not in services:
        refresh_token = session.get('refresh_token')
        uri = session.get('uri')

        # No service in memory â€“ rebuild it cleanly
        service = DispatcharrService()
        try:
            # This restores access token + client + headers
            service.authenticate_with_refresh(refresh_token, uri)
            service.apply_test_settings(log=False)
        except Exception as e:
            logger.warning(f"Failed to restore authenticated service: {e}")
            return None

        # Save restored instance
        services[session_id] = service

    return services[session_id]


def cleanup_old_tasks():
    """Clean up completed tasks older than 1 hour"""
    current_time = time.time()
    to_remove = []

    for task_id, task_info in background_tasks.items():
        if task_info['status'] in ['completed', 'error', 'stopped']:
            end_time = task_info.get('end_time', 0)
            if end_time > 0 and (current_time - end_time) > 3600:  # 1 hour
                to_remove.append(task_id)

    for task_id in to_remove:
        del background_tasks[task_id]
        logger.info(f"Cleaned up old task: {task_id}")


def run_background_task(task_id, session_id, service, channel_names):
    """
    Run processing task in background thread
    This function continues even if client disconnects
    """
    task_info = background_tasks[task_id]
    output_buffer = task_info['output_buffer']

    def progress_callback(message):
        """Send progress updates and store in buffer"""
        # Always store in buffer
        output_buffer.append(message)

        # Check if stop was requested
        if task_info['stop_requested']:
            raise Exception("Processing stopped by user")

        # Try to send via WebSocket if client still connected
        try:
            socketio.emit('output', {
                'message': message,
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            # Client disconnected, but we continue processing
            pass

    async def run_with_stop_check():
        """Run the reordering with periodic stop checks"""

        # Convert callback to sync function for async context
        start_time = time.time()
        def sync_callback(msg):
            progress_callback(msg)

        # Get channel data
        sync_callback("🔍 Fetching channel data...")
        channels = service.get_channels()

        # Filter to only selected channels
        selected_channels = [ch.get('name') for ch in channels if ch.get('name') in channel_names]

        if not selected_channels:
            sync_callback(f"⛔ None of the selected channels found")
            return

        sync_callback(f"ℹ️ Found {len(selected_channels)} channels to process")
        sync_callback("")

        # Process channels
        try:
            result = await service.reorder_multiple_channels(
                selected_channels,
                progress_callback=sync_callback
            )

            # Store results
            task_info['results'] = result
            sync_callback("")
            sync_callback("=" * 60)
            sync_callback("✅ Processing complete!")
            sync_callback(f"📊 Successfully processed {len(result)} channels")
            sync_callback(f"⏱️ Total time: {(time.time()-start_time):.1f}s")

        except Exception as e:
            if "stopped by user" in str(e).lower():
                sync_callback("")
                sync_callback("⛔ Processing stopped by user")
                task_info['status'] = 'stopped'
            else:
                raise

    try:
        task_info['status'] = 'running'
        task_info['start_time'] = time.time()

        logger.info(f"[Task {task_id}] Started processing {len(channel_names)} channels")

        # Run async task
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(run_with_stop_check())
            if task_info['status'] != 'stopped':
                task_info['status'] = 'completed'
        finally:
            loop.close()

    except Exception as e:
        logger.error(f"[Task {task_id}] Error: {e}")
        task_info['status'] = 'error'
        progress_callback(f"❌ Error: {str(e)}")

        # Try to send error via WebSocket
        try:
            socketio.emit('error', {
                'message': str(e),
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            pass

    finally:
        # Always mark end time
        task_info['end_time'] = time.time()
        duration = task_info['end_time'] - task_info['start_time']
        logger.info(f"[Task {task_id}] Finished. Status: {task_info['status']}, Duration: {duration:.1f}s")

        # Send completion notification
        try:
            socketio.emit('task_complete', {
                'task_id': task_id,
                'status': task_info['status']
            }, room=task_info.get('socket_id'))
        except:
            pass

        # Schedule cleanup
        threading.Timer(3600, lambda: background_tasks.pop(task_id, None)).start()


def run_cleanup_task(task_id, session_id, service, unused_stream_ids):
    """
    Run stream cleanup task in background thread
    This function continues even if client disconnects
    """
    task_info = background_tasks[task_id]
    output_buffer = task_info['output_buffer']

    def progress_callback(message):
        """Send progress updates and store in buffer"""
        # Always store in buffer
        output_buffer.append(message)

        # Try to send via WebSocket if client still connected
        try:
            socketio.emit('output', {
                'message': message,
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            # Client disconnected, but we continue processing
            pass

    try:
        # Update task status
        task_info['status'] = 'running'

        # Log start
        progress_callback("🚀 Starting unused stream removal...")
        progress_callback(f"Task ID: {task_id}")
        progress_callback(f"Removing {len(unused_stream_ids)} unused streams...")
        progress_callback(f"Note: This task will continue even if you close the browser.\n")

        # Run the cleanup
        result = service.remove_unused_streams(unused_stream_ids, progress_callback)

        # Send completion message
        task_info['status'] = 'completed'
        removed_count = result.get('removed_count', 0)
        completion_msg = f'\n✅ Cleanup complete: {removed_count} unused streams removed'
        progress_callback(completion_msg)
        logger.info(f"[Task {task_id}] Completed cleanup: {removed_count} streams removed")

        # Notify client if still connected
        try:
            socketio.emit('complete', {
                'message': f'Cleanup complete: {removed_count} unused streams removed',
                'result': result,
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            pass

        task_info['result'] = result

    except Exception as e:
        task_info['status'] = 'error'
        error_msg = f'\n❌ Error during cleanup: {str(e)}'
        progress_callback(error_msg)
        logger.error(f"[Task {task_id}] Error during cleanup: {e}")

        # Notify client if still connected
        try:
            socketio.emit('error', {
                'message': f'Error: {str(e)}',
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            pass

    finally:
        # Always mark end time
        task_info['end_time'] = time.time()
        duration = task_info['end_time'] - task_info['start_time']
        logger.info(f"[Task {task_id}] Finished. Status: {task_info['status']}, Duration: {duration:.1f}s")

        # Send completion notification
        try:
            socketio.emit('task_complete', {
                'task_id': task_id,
                'status': task_info['status']
            }, room=task_info.get('socket_id'))
        except:
            pass

        # Schedule cleanup
        threading.Timer(3600, lambda: background_tasks.pop(task_id, None)).start()


def run_import_mapping_task(task_id, session_id, service, mapping_data, target_account_id):
    """
    Run import mapping task in background thread
    This function continues even if client disconnects
    """
    task_info = background_tasks[task_id]
    output_buffer = task_info['output_buffer']

    def progress_callback(message):
        """Send progress updates and store in buffer"""
        # Always store in buffer
        output_buffer.append(message)

        # Try to send via WebSocket if client still connected
        try:
            socketio.emit('output', {
                'message': message,
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            # Client disconnected, but we continue processing
            pass

    try:
        # Update task status
        task_info['status'] = 'running'
        task_info['start_time'] = time.time()

        # Log start
        progress_callback("🔄 Starting stream mapping import...")
        progress_callback(f"Task ID: {task_id}")
        progress_callback(f"Target Account ID: {target_account_id}")
        progress_callback(f"Note: This task will continue even if you close the browser.\n")

        # Run the import
        stats = service.import_stream_mapping(
            mapping_data,
            target_account_id,
            progress_callback
        )

        # Send completion message
        task_info['status'] = 'completed'
        task_info['result'] = stats
        
        completion_msg = f'\n✅ Import complete!'
        progress_callback(completion_msg)
        progress_callback(f"📊 Channels updated: {stats.get('channels_updated', 0)}")
        progress_callback(f"📊 Total streams added: {stats.get('total_streams_added', 0)}")
        
        logger.info(f"[Task {task_id}] Completed import: {stats}")

        # Notify client if still connected
        try:
            socketio.emit('complete', {
                'message': f"Import complete: {stats.get('channels_updated', 0)} channels updated",
                'result': stats,
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            pass

    except Exception as e:
        task_info['status'] = 'error'
        error_msg = f'\n❌ Error during import: {str(e)}'
        progress_callback(error_msg)
        logger.error(f"[Task {task_id}] Error during import: {e}")

        # Notify client if still connected
        try:
            socketio.emit('error', {
                'message': f'Error: {str(e)}',
                'task_id': task_id
            }, room=task_info.get('socket_id'))
        except:
            pass

    finally:
        # Always mark end time
        task_info['end_time'] = time.time()
        duration = task_info['end_time'] - task_info['start_time']
        logger.info(f"[Task {task_id}] Finished. Status: {task_info['status']}, Duration: {duration:.1f}s")

        # Send completion notification
        try:
            socketio.emit('task_complete', {
                'task_id': task_id,
                'status': task_info['status']
            }, room=task_info.get('socket_id'))
        except:
            pass

        # Schedule cleanup
        threading.Timer(3600, lambda: background_tasks.pop(task_id, None)).start()
        

@app.route('/')
def index():
    """Main page"""
    return render_template('index.html')


@app.route('/api/uri-history', methods=['GET'])
def get_uri_history():
    """Get list of previously used URIs"""
    try:
        service = DispatcharrService()  # Temporary service just for DB access
        uris = service.test_db.get_uri_history(limit=10)

        return jsonify({
            'success': True,
            'uris': [uri['uri'] for uri in uris]
        })
    except Exception as e:
        logger.error(f"Error fetching URI history: {e}")
        return jsonify({'success': False, 'uris': []})


@app.route('/api/login', methods=['POST'])
def login():
    """Authenticate with Dispatcharr"""
    data = request.get_json()
    username = data.get('username')
    password = data.get('password')
    uri = data.get('uri', '').strip()

    # Remove trailing slash if present
    if uri.endswith('/'):
        uri = uri[:-1]

    if not username or not password:
        return jsonify({'error': 'Username and password required'}), 400

    if not uri:
        return jsonify({'error': 'Dispatcharr URI required'}), 400

    try:
        # Create new service instance
        session_id = str(uuid.uuid4())
        session['session_id'] = session_id

        service = DispatcharrService()
        token_data = service.authenticate(username, password, uri)

        # Save URI to history
        service.test_db.save_uri(uri, username)

        # Store service
        services[session_id] = service

        # Apply saved test settings for this Dispatcharr instance to the stream checker
        service.apply_test_settings(log=False)

        # Mark session as authenticated
        session['authenticated'] = True
        session['username'] = username
        session['uri'] = uri
        session['refresh_token'] = token_data['refresh']
        session['last_refresh'] = time.time()
        session.permanent = True

        logger.info(f"User {username} authenticated successfully")

        return jsonify({
            'success': True,
            'message': 'Authentication successful',
            'access_token': token_data['access'],
            'refresh_token': token_data['refresh']
        })

    except AuthenticationError as e:
        logger.error(f"Authentication failed: {e}")
        return jsonify({'error': str(e)}), 401
    except Exception as e:
        logger.error(f"Login error: {e}")
        return jsonify({'error': 'Authentication failed'}), 500


@app.route('/api/refresh-token', methods=['POST'])
def refresh_token():
    """Refresh access token"""
    # Allow empty / invalid JSON without raising BadRequest
    data = request.get_json(silent=True) or {}

    # Prefer body "refresh_token" if provided, otherwise use session
    refresh_token = data.get('refresh_token') or session.get('refresh_token')

    if not refresh_token:
        return jsonify({'error': 'Refresh token required'}), 400

    session_id = session.get('session_id')
    if not session_id or session_id not in services:
        return jsonify({'error': 'Invalid session'}), 401

    try:
        service = services[session_id]
        new_access_token = service.refresh_token(refresh_token)

        # Update session timestamp
        session['last_refresh'] = time.time()

        logger.info(f"Token refreshed successfully for session {session_id}")

        return jsonify({
            'success': True,
            'access_token': new_access_token
        })

    except AuthenticationError as e:
        logger.error(f"Token refresh failed: {e}")
        # Clear session on refresh failure
        session_id = session.get('session_id')
        if session_id and session_id in services:
            del services[session_id]
        session.pop('authenticated', None)
        session.pop('session_id', None)
        return jsonify({'error': 'Token refresh failed', 'expired': True}), 401
    except Exception as e:
        logger.error(f"Token refresh error: {e}")
        return jsonify({'error': 'Token refresh failed'}), 500


@app.route('/api/logout', methods=['POST'])
def logout():
    """Logout and clear session"""
    session_id = session.get('session_id')

    # Note: We don't delete the service immediately if there are active tasks
    if session_id:
        active_tasks_for_session = [
            task_id for task_id, task_info in background_tasks.items()
            if task_info['session_id'] == session_id and task_info['status'] == 'running'
        ]

        if active_tasks_for_session:
            logger.info(f"User logged out but {len(active_tasks_for_session)} tasks still running")
            # Mark for delayed cleanup
            threading.Timer(3600, lambda: services.pop(session_id, None)).start()
        else:
            # No active tasks, safe to delete
            services.pop(session_id, None)

    session.pop('authenticated', None)
    session.pop('session_id', None)
    return jsonify({'success': True})


@app.route('/api/status')
def status():
    """Check authentication status"""
    authenticated = session.get('authenticated', False)
    username = session.get('username', '')
    session_id = session.get('session_id')

    # If session claims to be authenticated, verify the service still exists and is valid
    if authenticated and session_id:
        service = services.get(session_id)
        if not service or not service.is_authenticated:
            # Session is stale - clear it
            logger.warning(f"Stale session detected for user {username} - clearing")
            if session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            authenticated = False
            username = ''

    # Get active tasks for this session
    active_task_count = 0
    if session_id:
        active_task_count = sum(
            1 for task in background_tasks.values()
            if task['session_id'] == session_id and task['status'] == 'running'
        )

    return jsonify({
        'authenticated': authenticated,
        'username': username,
        'active_tasks': active_task_count
    })


@app.route('/api/channels', methods=['GET'])
@login_required
def get_channels():
    """Get all channels with test history"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        # Check if service is actually authenticated
        if not service.is_authenticated:
            # Session exists but service lost authentication
            logger.warning("Service exists but not authenticated - clearing session")
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get channels with test history
        channels = service.get_channels_with_test_history()

        # Format channels for frontend
        formatted_channels = []
        for ch in channels:
            channel_data = {
                'id': ch.get('id'),
                'number': ch.get('channel_number'),
                'name': ch.get('name'),
                'stream_count': len(ch.get('streams', [])),
                'logo_url': ch.get('logo', {}).get('url') if ch.get('logo') else None
            }

            # Add test history if available
            test_history = ch.get('test_history')
            if test_history:
                channel_data['last_tested'] = test_history.get('last_tested')
                channel_data['successful_streams'] = test_history.get('successful_streams', 0)
                channel_data['failed_streams'] = test_history.get('failed_streams', 0)
            else:
                channel_data['last_tested'] = None

            formatted_channels.append(channel_data)

        return jsonify({'channels': formatted_channels})

    except Exception as e:
        logger.error(f"Error fetching channels: {e}")
        # Check if it's an authentication error
        if 'not authenticated' in str(e).lower() or 'authenticate()' in str(e).lower():
            # Clear invalid session
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401
        return jsonify({'error': str(e)}), 500


@app.route('/api/channels/<int:channel_id>/streams', methods=['GET'])
@login_required
def get_channel_streams(channel_id):
    """Get streams for a specific channel with test history"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get all channels
        channels = service.get_channels()
        channel = next((ch for ch in channels if ch.get('id') == channel_id), None)

        if not channel:
            return jsonify({'error': 'Channel not found'}), 404

        # Get streams
        streams = channel.get('streams', [])

        # Get test history for the channel
        test_history_list = service.get_channel_test_history(channel_id, limit=5)

        # Format streams with test results from most recent test
        formatted_streams = []
        for stream in streams:
            stream_data = {
                'id': stream.get('id'),
                'url': stream.get('url'),
                'name': stream.get('name', ''),
                'position': stream.get('stream_position', 0)
            }

            # Find test result for this stream from the most recent test
            if test_history_list:
                most_recent_test = test_history_list[0]
                # Get stream tests for this channel test
                stream_tests = service.test_db.get_stream_test_results(most_recent_test['id'])

                # Find the matching stream test
                for stream_test in stream_tests:
                    if stream_test.get('stream_id') == stream.get('id'):
                        stream_data['test_result'] = {
                            'status': stream_test.get('status'),
                            'score': stream_test.get('score'),
                            'resolution': stream_test.get('resolution'),
                            'codec': stream_test.get('codec'),
                            'framerate': stream_test.get('framerate'),
                            'last_speed': stream_test.get('last_speed'),
                            'avg_bitrate_kbps': stream_test.get('avg_bitrate_kbps'),
                            'black_screen': bool(stream_test.get('black_screen', 0)),
                            'has_stutters': bool(stream_test.get('has_stutters', 0)),
                            'stutter_count': stream_test.get('stutter_count', 0),
                            'max_stutter_duration': stream_test.get('max_stutter_duration', 0),
                            'dropped_frames': stream_test.get('dropped_frames', 0),
                            'errors': stream_test.get('errors'),
                            'tested_at': stream_test.get('tested_at')
                        }
                        break

            formatted_streams.append(stream_data)

        # Sort by position
        formatted_streams.sort(key=lambda x: x['position'])

        return jsonify({
            'channel_id': channel_id,
            'channel_name': channel.get('name'),
            'streams': formatted_streams,
            'test_history_available': len(test_history_list) > 0
        })

    except Exception as e:
        logger.error(f"Error fetching channel streams: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/tasks', methods=['GET'])
@login_required
def get_tasks():
    """Get all tasks for current session"""
    session_id = session.get('session_id')
    if not session_id:
        return jsonify({'error': 'No session'}), 401

    # Clean up old tasks first
    cleanup_old_tasks()

    # Get tasks for this session
    user_tasks = []
    for task_id, task_info in background_tasks.items():
        if task_info['session_id'] == session_id:
            user_tasks.append({
                'task_id': task_id,
                'status': task_info['status'],
                'start_time': task_info['start_time'],
                'end_time': task_info.get('end_time'),
                'channel_count': len(task_info.get('channel_names', [])),
                'results': task_info.get('results', {})
            })

    return jsonify({'tasks': user_tasks})


@app.route('/api/unused-streams-info', methods=['GET'])
@login_required
def get_unused_streams_info():
    """Get information about unused streams without deleting them"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get unused streams info
        info = service.get_unused_streams_info()

        return jsonify({
            'success': True,
            'info': info
        })

    except Exception as e:
        logger.error(f"Error getting unused streams info: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/statistics/hosts', methods=['GET'])
@login_required
def get_host_statistics():
    """Get per-host statistics for the most recent test session"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        stats = service.get_latest_host_statistics()
        if not stats:
            return jsonify({
                'hosts': [],
                'summary': None,
                'has_stats': False,
                'message': 'No completed test sessions found'
            })

        hosts = stats.get('hosts', [])

        return jsonify({
            'hosts': hosts,
            'summary': stats.get('summary'),
            'has_stats': len(hosts) > 0
        })

    except Exception as e:
        logger.error(f"Error fetching host statistics: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/statistics/hosts/delete', methods=['POST'])
@login_required
def delete_host_statistics():
    """Delete stored test history for a specific account or host"""
    try:
        payload = request.get_json() or {}
        account_id = payload.get('account_id')
        host_value = payload.get('host')
        host = host_value.strip() if isinstance(host_value, str) else None

        if account_id is not None:
            try:
                account_id = int(account_id)
            except (TypeError, ValueError):
                return jsonify({'error': 'Invalid account_id'}), 400

        if account_id is None and not host:
            return jsonify({'error': 'account_id or host is required'}), 400

        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        deleted = service.delete_host_statistics(
            account_id=account_id,
            host=host
        )
        stats = service.get_latest_host_statistics()

        return jsonify({
            'success': True,
            'deleted': deleted,
            'hosts': stats.get('hosts', []) if stats else [],
            'summary': stats.get('summary') if stats else None,
            'has_stats': bool(stats and stats.get('hosts'))
        })

    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    except Exception as e:
        logger.error(f"Error deleting host statistics: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/accounts/xc', methods=['GET'])
@login_required
def get_xc_accounts():
    """Get list of XC (Xtream Codes) accounts"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get all accounts
        accounts = service.client.get_accounts()

        # Filter XC accounts
        xc_accounts = [
            {
                'id': acc.get('id'),
                'name': acc.get('name')
            }
            for acc in accounts
            if acc.get('account_type') == 'XC'
        ]

        return jsonify({
            'success': True,
            'accounts': xc_accounts
        })

    except Exception as e:
        logger.error(f"Error getting XC accounts: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/mappings/generate/<int:account_id>', methods=['POST'])
@login_required
def generate_mapping(account_id):
    """Generate and save stream mapping for an account"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Generate and save mapping
        mapping_data = service.save_stream_mapping(account_id)

        if not mapping_data:
            return jsonify({'error': 'Failed to generate mapping'}), 500

        return jsonify({
            'success': True,
            'mapping': mapping_data
        })

    except Exception as e:
        logger.error(f"Error generating mapping: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/mappings/<int:account_id>', methods=['GET'])
@login_required
def get_mapping(account_id):
    """Get saved stream mapping for an account"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get mapping
        mapping_data = service.get_stream_mapping(account_id)

        if not mapping_data:
            return jsonify({'error': 'Mapping not found'}), 404

        return jsonify({
            'success': True,
            'mapping': mapping_data
        })

    except Exception as e:
        logger.error(f"Error getting mapping: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/mappings', methods=['GET'])
@login_required
def get_all_mappings():
    """Get all saved stream mappings"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get all mappings
        mappings = service.get_all_stream_mappings()

        return jsonify({
            'success': True,
            'mappings': mappings
        })

    except Exception as e:
        logger.error(f"Error getting mappings: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/mappings/import', methods=['POST'])
@login_required
def import_mapping():
    """Import stream mapping to target account - returns task ID for background processing"""
    try:
        service = get_service()
        if not service:
            return jsonify({'error': 'Service not initialized'}), 500

        if not service.is_authenticated:
            session_id = session.get('session_id')
            if session_id and session_id in services:
                del services[session_id]
            session.pop('authenticated', None)
            session.pop('session_id', None)
            return jsonify({'error': 'Session expired. Please login again.', 'expired': True}), 401

        # Get request data
        data = request.get_json()
        mapping_data = data.get('mapping')
        target_account_id = data.get('target_account_id')

        if not mapping_data:
            return jsonify({'error': 'Mapping data required'}), 400

        if not target_account_id:
            return jsonify({'error': 'Target account ID required'}), 400

        # Validate mapping data structure
        if not isinstance(mapping_data, dict) or 'mappings' not in mapping_data:
            return jsonify({'error': 'Invalid mapping data format'}), 400

        # Validate target account exists and is XC type
        accounts = service.client.get_accounts()
        target_account = next((acc for acc in accounts if acc.get('id') == target_account_id), None)
        
        if not target_account:
            return jsonify({'error': f'Target account {target_account_id} not found'}), 404
            
        if target_account.get('account_type') != 'XC':
            return jsonify({'error': f'Account {target_account.get("name")} is not an XC account'}), 400

        # Create unique task ID
        task_id = str(uuid.uuid4())
        session_id = session.get('session_id')

        # Initialize task info
        background_tasks[task_id] = {
            'session_id': session_id,
            'status': 'pending',
            'task_type': 'import_mapping',
            'target_account_id': target_account_id,
            'mapping_name': mapping_data.get('service', 'Unknown'),
            'output_buffer': TaskOutputBuffer(),
            'stop_requested': False,
            'socket_id': None  # Will be set by WebSocket if client connects
        }

        # Start background thread
        thread = threading.Thread(
            target=run_import_mapping_task,
            args=(task_id, session_id, service, mapping_data, target_account_id),
            daemon=True
        )
        background_tasks[task_id]['thread'] = thread
        thread.start()

        logger.info(f"Started import task {task_id} for account {target_account_id}")

        return jsonify({
            'success': True,
            'task_id': task_id,
            'message': 'Import started in background'
        })

    except ValueError as e:
        logger.error(f"Validation error importing mapping: {e}")
        return jsonify({'error': str(e)}), 400
    except Exception as e:
        logger.error(f"Error starting import: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/tasks/<task_id>/output', methods=['GET'])
@login_required
def get_task_output(task_id):
    """Get output for a specific task"""
    session_id = session.get('session_id')

    if task_id not in background_tasks:
        return jsonify({'error': 'Task not found'}), 404

    task_info = background_tasks[task_id]

    # Verify task belongs to this session
    if task_info['session_id'] != session_id:
        return jsonify({'error': 'Access denied'}), 403

    # Get timestamp parameter for incremental updates
    since = request.args.get('since', type=float, default=0)

    if since > 0:
        output = task_info['output_buffer'].get_since(since)
    else:
        output = task_info['output_buffer'].get_all()

    return jsonify({
        'task_id': task_id,
        'status': task_info['status'],
        'output': output,
        'latest_timestamp': output[-1]['timestamp'] if output else 0
    })


@socketio.on('connect')
def handle_connect():
    """Handle WebSocket connection"""
    logger.info(f"Client connected: {request.sid}")
    emit('connected', {'message': 'Connected to Dispatcharr Manager'})


@socketio.on('disconnect')
def handle_disconnect():
    """Handle WebSocket disconnection"""
    logger.info(f"Client disconnected: {request.sid}")
    # Note: Tasks continue running even after disconnect


@socketio.on('test_and_reorder')
def handle_test_and_reorder(data):
    """Handle stream testing and reordering - starts background task"""
    channel_names = [x for x in data.get('channels', [])]

    if not channel_names:
        emit('error', {'message': 'No channels selected'})
        return

    # Get service from session
    session_id = session.get('session_id')
    logger.info(f"WebSocket session_id: {session_id}")

    if not session_id or session_id not in services:
        logger.error(f"Authentication failed - session_id: {session_id}, authenticated: {session.get('authenticated')}")
        emit('error', {'message': 'Not authenticated. Please refresh the page and try again.'})
        return

    service = services[session_id]

    # Create unique task ID
    task_id = str(uuid.uuid4())

    # Initialize task info
    background_tasks[task_id] = {
        'session_id': session_id,
        'status': 'pending',
        'channel_names': channel_names,
        'output_buffer': TaskOutputBuffer(),
        'stop_requested': False,
        'socket_id': request.sid
    }

    # Start background thread
    thread = threading.Thread(
        target=run_background_task,
        args=(task_id, session_id, service, channel_names),
        daemon=True
    )
    background_tasks[task_id]['thread'] = thread
    thread.start()

    # Return task ID to client
    emit('task_started', {'task_id': task_id})
    logger.info(f"Started task {task_id} for session {session_id} with {len(channel_names)} channels")


@socketio.on('remove_unused_streams')
def handle_remove_unused_streams(data):
    """Handle unused stream removal - starts background task"""

    unused_stream_ids = data.get('unused_stream_ids', [])

    if not unused_stream_ids:
        emit('error', {'message': 'No stream IDs provided'})
        return

    # Get service from session
    session_id = session.get('session_id')
    logger.info(f"WebSocket session_id for cleanup: {session_id}")

    if not session_id or session_id not in services:
        logger.error(f"Authentication failed - session_id: {session_id}, authenticated: {session.get('authenticated')}")
        emit('error', {'message': 'Not authenticated. Please refresh the page and try again.'})
        return

    service = services[session_id]

    # Create new background task
    task_id = str(uuid.uuid4())

    task_info = {
        'task_id': task_id,
        'session_id': session_id,
        'socket_id': request.sid,
        'status': 'pending',
        'stop_requested': False,
        'output_buffer': TaskOutputBuffer(),
        'start_time': time.time(),
        'end_time': None,
        'task_type': 'cleanup',
        'result': {}
    }

    background_tasks[task_id] = task_info

    # Start background thread
    thread = threading.Thread(
        target=run_cleanup_task,
        args=(task_id, session_id, service, unused_stream_ids),
        daemon=True
    )
    thread.start()

    task_info['thread'] = thread

    logger.info(f"Started cleanup task {task_id} for {len(unused_stream_ids)} streams")

    # Send task ID to client
    emit('task_started', {
        'task_id': task_id
    })
    
    
@socketio.on('import_mapping')
def handle_import_mapping(data):
    """Handle import mapping via WebSocket - starts background task"""
    
    mapping_data = data.get('mapping')
    target_account_id = data.get('target_account_id')

    if not mapping_data:
        emit('error', {'message': 'Mapping data required'})
        return

    if not target_account_id:
        emit('error', {'message': 'Target account ID required'})
        return

    # Get service from session
    session_id = session.get('session_id')
    logger.info(f"WebSocket session_id for import: {session_id}")

    if not session_id or session_id not in services:
        logger.error(f"Authentication failed - session_id: {session_id}")
        emit('error', {'message': 'Not authenticated. Please refresh the page and try again.'})
        return

    service = services[session_id]

    # Validate mapping data structure
    if not isinstance(mapping_data, dict) or 'mappings' not in mapping_data:
        emit('error', {'message': 'Invalid mapping data format'})
        return

    # Validate target account
    try:
        accounts = service.client.get_accounts()
        target_account = next((acc for acc in accounts if acc.get('id') == target_account_id), None)
        
        if not target_account:
            emit('error', {'message': f'Target account {target_account_id} not found'})
            return
            
        if target_account.get('account_type') != 'XC':
            emit('error', {'message': f'Account {target_account.get("name")} is not an XC account'})
            return
    except Exception as e:
        emit('error', {'message': f'Failed to validate account: {str(e)}'})
        return

    # Create new background task
    task_id = str(uuid.uuid4())

    task_info = {
        'task_id': task_id,
        'session_id': session_id,
        'socket_id': request.sid,
        'status': 'pending',
        'stop_requested': False,
        'output_buffer': TaskOutputBuffer(),
        'start_time': time.time(),
        'end_time': None,
        'task_type': 'import_mapping',
        'target_account_id': target_account_id,
        'mapping_name': mapping_data.get('service', 'Unknown'),
        'result': {}
    }

    background_tasks[task_id] = task_info

    # Start background thread
    thread = threading.Thread(
        target=run_import_mapping_task,
        args=(task_id, session_id, service, mapping_data, target_account_id),
        daemon=True
    )
    thread.start()

    task_info['thread'] = thread

    logger.info(f"Started import task {task_id} via WebSocket for account {target_account_id}")

    # Send task ID to client
    emit('task_started', {
        'task_id': task_id,
        'task_type': 'import_mapping'
    })


@socketio.on('stop_task')
def handle_stop_task(data):
    """Handle request to stop a task"""
    task_id = data.get('task_id')
    session_id = session.get('session_id')

    if not task_id or task_id not in background_tasks:
        emit('error', {'message': 'Task not found'})
        return

    task_info = background_tasks[task_id]

    # Verify task belongs to this session
    if task_info['session_id'] != session_id:
        emit('error', {'message': 'Access denied'})
        return

    # Set stop flag
    task_info['stop_requested'] = True
    logger.info(f"Stop requested for task {task_id}")

    emit('task_stopping', {'task_id': task_id})


@app.route('/api/settings', methods=['GET'])
@login_required
def get_settings():
    service = get_service()
    if not service:
        return jsonify({'error': 'Service not initialized'}), 500

    uri = service.dispatcharr_uri
    settings = service.test_db.load_settings(uri)

    if settings:
        return jsonify({'success': True, 'settings': settings})

    # Defaults if nothing saved yet
    return jsonify({
        'success': True,
        'settings': {
            'concurrency': 4,
            'test_duration': 30
        }
    })


@app.route('/api/settings', methods=['POST'])
@login_required
def save_settings():
    data = request.get_json()
    concurrency = int(data.get('concurrency'))
    test_duration = int(data.get('test_duration'))

    service = get_service()
    if not service:
        return jsonify({'error': 'Service not initialized'}), 500

    uri = service.dispatcharr_uri

    service.test_db.save_settings(uri, concurrency, test_duration)
    service.apply_test_settings(log=False)

    return jsonify({'success': True})


@app.route('/api/saved-mappings', methods=['GET'])
@login_required
def get_saved_mappings():
    """Get all saved stream mappings"""
    service = get_service()
    if not service:
        return jsonify({'error': 'Not authenticated'}), 401

    try:
        mappings = service.get_all_stream_mappings()
        return jsonify({'mappings': mappings})
    except Exception as e:
        logger.error(f"Error getting saved mappings: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/api/saved-mappings/<int:account_id>', methods=['DELETE'])
@login_required
def delete_saved_mapping(account_id):
    """Delete a saved stream mapping"""
    service = get_service()
    if not service:
        return jsonify({'error': 'Not authenticated'}), 401

    try:
        service.test_db.delete_stream_mapping(service.dispatcharr_uri, account_id)
        logger.info(f"Deleted mapping for account {account_id}")
        return jsonify({'success': True})
    except Exception as e:
        logger.error(f"Error deleting mapping: {e}")
        return jsonify({'error': str(e)}), 500


if __name__ == '__main__':
    socketio.run(app, host='0.0.0.0', port=9292, debug=True, allow_unsafe_werkzeug=True)
