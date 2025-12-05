// Dispatcharr Manager Client Application
// WITH TEST HISTORY AND EXPANDABLE STREAMS
class DispatcharrManager {
    constructor() {
        this.channels = [];
        this.selectedChannels = new Set();
        this.expandedChannels = new Set();
        this.channelStreams = {};  // Cache for channel streams
        this.socket = null;
        this.isProcessing = false;
        this.currentTaskId = null;
        this.unusedStreamIds = [];
        this.outputPollInterval = null;
        this.uriHistory = [];  // Store URI history
        this.refreshToken = null;
        this.refreshInterval = null;
        this.lastActivity = Date.now();

        // Sorting and filtering state
        this.currentSort = { column: null, direction: 'asc' };
        this.currentFilter = 'all'; // all, never, last5days, last14days, ever

        // Sorting and filtering state
        this.currentSort = { column: null, direction: 'asc' };
        this.currentFilter = 'all'; // all, never, last5days, last14days, ever

        // Statistics modal state
        this.statisticsData = [];
        this.statisticsSort = { column: 'avg_score', direction: 'desc' };

        this.init();
    }

    init() {
        // Track user activity for session management
        this.trackUserActivity();

        // Load URI history first
        this.loadUriHistory();

        // Check authentication status
        this.checkAuthStatus();

        // Setup event listeners
        this.setupEventListeners();

        // Load user settings
        this.loadSettings();
    }

    async apiFetch(url, options = {}) {
        const res = await fetch(url, {
            ...options,
            credentials: 'include'
            });

        if (res.status === 401) {
            console.warn("401 from:", url);
            this.handleSessionExpired();
            throw new Error("Session expired");
            }

        return res;
    }

    trackUserActivity() {
        // Track various user activities to determine if session should stay active
        const events = ['mousedown', 'mousemove', 'keypress', 'scroll', 'touchstart', 'click'];

        const updateActivity = () => {
            this.lastActivity = Date.now();
        };

        events.forEach(event => {
            document.addEventListener(event, updateActivity, true);
        });

        // Check activity every 5 minutes
        setInterval(() => {
            const timeSinceActivity = Date.now() - this.lastActivity;
            const dayInMs = 24 * 60 * 60 * 1000;

            // If no activity for more than 24 hours, stop refreshing tokens
            if (timeSinceActivity > dayInMs) {
                this.stopTokenRefresh();
                this.handleSessionExpired();
            }
        }, 5 * 60 * 1000); // Check every 5 minutes
    }

    startTokenRefresh(refreshToken) {
        if (!refreshToken) return;

        this.refreshToken = refreshToken;

        // Clear any existing interval
        this.stopTokenRefresh();

        // Refresh token every 10 minutes
        this.refreshInterval = setInterval(async () => {
            await this.doTokenRefresh();
        }, 10 * 60 * 1000); // 10 minutes

        console.log('Token refresh started - will refresh every 20 minutes');
    }

    stopTokenRefresh() {
        if (this.refreshInterval) {
            clearInterval(this.refreshInterval);
            this.refreshInterval = null;
            console.log('Token refresh stopped');
        }
        this.refreshToken = null;
    }

    async doTokenRefresh() {
        if (!this.refreshToken) return;

        const inactive = Date.now() - this.lastActivity;
        if (inactive > 24 * 60 * 60 * 1000) {
            this.stopTokenRefresh();
            this.handleSessionExpired();
            return;
        }

        try {
            const payload = this.refreshToken
                ? { refresh_token: this.refreshToken }
                : {};

            const response = await fetch('/api/refresh-token', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'include',
                body: JSON.stringify(payload || {})
            });

            const text = await response.text(); // ðŸ‘ˆ debug
            console.log('refresh-token status:', response.status);
            console.log('refresh-token body:', text);

            if (!response.ok) {
                console.warn("Token refresh failed");
                this.stopTokenRefresh();
                this.handleSessionExpired();
                return;
            }

        } catch (err) {
            console.error("Refresh error:", err);
            // If offline or network error â€” do NOTHING (retry next interval)
        }
    }


    async checkAuthStatus() {
        try {
            const response = await fetch('/api/status', {
                credentials: 'include'
            });

            const data = await response.json();

            if (!data.authenticated) {
                await this.showLogin();
                return;
            }

            // VALIDATION: only now do immediate refresh
            const refreshRes = await fetch('/api/refresh-token', {
                method: 'POST',
                credentials: 'include'
            });

            if (!refreshRes.ok) {
                this.handleSessionExpired();
                return;
            }

            // Good session â€” show app
            this.showApp(data.username);
            if (!this.refreshInterval) {
                this.startTokenRefresh('existing_session');
            }

            if (!this.socket) {
                this.initWebSocket();
            }

            // â¬‡ï¸ add this:
            await this.checkActiveTasks();

            await this.loadChannels();

        } catch (error) {
            console.error('Error checking auth status:', error);
            this.showLogin();
        }
    }

    async checkActiveTasks() {
        try {
            const response = await fetch('/api/tasks', {
                credentials: 'include'
            });

            // Not logged in yet â€“ totally fine, just skip
            if (response.status === 401) {
                return;
            }

            if (!response.ok) {
                console.error('Error checking active tasks:', await response.text());
                return;
            }

            const data = await response.json();
            const runningTasks = (data.tasks || []).filter(t => t.status === 'running');

            if (runningTasks.length > 0) {
                const task = runningTasks[0];
                this.reconnectToTask(task.task_id);
            }
        } catch (error) {
            console.error('Error checking active tasks:', error);
        }
    }

    reconnectToTask(taskId) {
        this.currentTaskId = taskId;
        this.isProcessing = true;
        this.updateProcessingUI(true);

        if (this.socket && this.socket.connected) {
            this.socket.emit('reconnect_task', { task_id: taskId });
        }

        this.startOutputPolling(taskId);

        this.addOutput(`🔧 Reconnected to running task: ${taskId}`, 'info');
    }

    startOutputPolling(taskId, lastTimestamp = 0) {
        if (this.outputPollInterval) {
            clearInterval(this.outputPollInterval);
        }

        let currentTimestamp = lastTimestamp;

        this.outputPollInterval = setInterval(async () => {
            try {
                const response = await fetch(
                    `/api/tasks/${taskId}/output?since=${currentTimestamp + 1}`,
                    { credentials: 'include' }
                );

                if (response.ok) {
                    const data = await response.json();

                    // Add new output lines
                    data.output.forEach(line => {
                        this.addOutput(line.message);
                    });

                    // Update timestamp
                    if (data.latest_timestamp > currentTimestamp) {
                        currentTimestamp = data.latest_timestamp;
                    }

                    // Check if task completed
                    if (data.status !== 'running') {
                        clearInterval(this.outputPollInterval);
                        this.outputPollInterval = null;
                        this.stopProcessingUI();

                        if (data.status === 'completed') {
                            this.addOutput('\n✅ Task completed!', 'success');
                        } else if (data.status === 'stopped') {
                            this.addOutput('\n⛔ Task stopped', 'warning');
                        } else if (data.status === 'error') {
                            this.addOutput('\n❌ Task failed', 'error');
                        }

                        // Reload channels to see updates
                        setTimeout(() => this.loadChannels(), 1000);
                    }
                }
            } catch (error) {
                console.error('Error polling output:', error);
            }
        }, 2000); // Poll every 2 seconds
    }

    stopOutputPolling() {
        if (this.outputPollInterval) {
            clearInterval(this.outputPollInterval);
            this.outputPollInterval = null;
        }
    }

    stopProcessingUI() {
        this.isProcessing = false;
        this.currentTaskId = null;
        this.updateProcessingUI(false);
    }

    initWebSocket() {
        this.socket = io({
            transports: ['websocket', 'polling'],
            withCredentials: true
        });

        this.socket.on('connect', () => {
            console.log('WebSocket connected');
        });

        this.socket.on('disconnect', () => {
            console.log('WebSocket disconnected');
        });

        this.socket.on('output', (data) => {
            this.addOutput(data.message);
        });

        this.socket.on('task_started', (data) => {
            this.currentTaskId = data.task_id;
            // this.startOutputPolling(data.task_id);
            this.addOutput(`🚀 Task started: ${data.task_id}`, 'info');
        });

        this.socket.on('task_complete', (data) => {
            this.stopOutputPolling();
            this.stopProcessingUI();
            this.addOutput(`✅ Task completed: ${data.task_id}`, 'success');
            this.loadChannels();
        });

        this.socket.on('task_stopping', (data) => {
            this.addOutput(`⛔ Stopping task: ${data.task_id}`, 'warning');
        });

        this.socket.on('error', (data) => {
            this.addOutput(`❌ Error: ${data.message}`, 'error');
        });
    }

    setupEventListeners() {
        document.getElementById('loginForm').addEventListener('submit', (e) => {
            e.preventDefault();
            this.login();
        });

        // URI Select dropdown change handler
        document.getElementById('uriSelect').addEventListener('change', (e) => {
            const value = e.target.value;
            const uriInput = document.getElementById('uriInput');

            if (value === '__custom__') {
                // User selected "Provide another instance..."
                uriInput.style.display = 'block';
                uriInput.value = this.uriHistory[0] || '';
                uriInput.focus();
                e.target.style.display = 'none';
            } else {
                // User selected a URI from history
                uriInput.value = value;
            }
        });

        document.getElementById('logoutBtn').addEventListener('click', () => {
            this.logout();
        });

        document.getElementById('refreshBtn').addEventListener('click', () => {
            this.loadChannels();
        });

        document.getElementById('selectAllBtn').addEventListener('click', () => {
            this.selectAll();
        });

        document.getElementById('deselectAllBtn').addEventListener('click', () => {
            this.deselectAll();
        });

        document.getElementById('processBtn').addEventListener('click', () => {
            this.startProcessing();
        });

        document.getElementById('stopBtn').addEventListener('click', () => {
            this.stopProcessing();
        });

        document.getElementById('clearOutputBtn').addEventListener('click', () => {
            this.clearOutput();
        });

        document.getElementById('searchInput').addEventListener('input', (e) => {
            this.filterChannels(e.target.value);
        });

        // Sorting headers
        document.getElementById('sortByNumber').addEventListener('click', () => {
            this.sortChannels('number');
        });

        document.getElementById('sortByName').addEventListener('click', () => {
            this.sortChannels('name');
        });

        document.getElementById('sortByStreams').addEventListener('click', () => {
            this.sortChannels('streams');
        });

        document.getElementById('sortByLastTest').addEventListener('click', () => {
            this.sortChannels('lastTest');
        });

        document.getElementById('selectAllCheckbox').addEventListener('change', (e) => {
            if (e.target.checked) {
                this.selectAll();
            } else {
                this.deselectAll();
            }
        });

        document.querySelectorAll('.filter-btn').forEach(btn => {
            btn.addEventListener('click', (e) => {
                const value = e.target.dataset.value;

                // Update current filter
                this.currentFilter = value;

                // Apply button active style
                document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
                e.target.classList.add('active');

                // Re-render channels
                this.renderChannels();
            });
        });

        document.getElementById('cleanupBtn').addEventListener('click', () => {
            this.startCleanup();
        });

        // Cleanup modal buttons
        document.getElementById('closeCleanupModal').addEventListener('click', () => {
            this.hideCleanupModal();
        });

        document.getElementById('cancelCleanup').addEventListener('click', () => {
            this.hideCleanupModal();
        });

        document.getElementById('confirmCleanup').addEventListener('click', () => {
            this.confirmCleanup();
        });

        // Mapping modal buttons
        document.getElementById('mappingBtn').addEventListener('click', () => {
            this.showMappingModal();
        });

        document.getElementById('closeMappingModal').addEventListener('click', () => {
            this.hideMappingModal();
        });

        document.getElementById('cancelMapping').addEventListener('click', () => {
            this.hideMappingModal();
        });

        // Import modal buttons
        document.getElementById('importBtn').addEventListener('click', () => {
            this.showImportModal();
        });

        document.getElementById('closeImportModal').addEventListener('click', () => {
            this.hideImportModal();
        });

        document.getElementById('cancelImport').addEventListener('click', () => {
            this.hideImportModal();
        });

        document.getElementById('uploadMappingBtn').addEventListener('click', () => {
            document.getElementById('mappingFileInput').click();
        });

        document.getElementById('mappingFileInput').addEventListener('change', (e) => {
            this.handleMappingFileUpload(e);
        });

        document.getElementById('selectSavedMappingBtn').addEventListener('click', () => {
            this.showSavedMappingsList();
        });

        document.getElementById('changeMappingBtn').addEventListener('click', () => {
            this.resetImportStep1();
        });

        document.getElementById('importBackBtn').addEventListener('click', () => {
            this.importGoBack();
        });

        document.getElementById('importNextBtn').addEventListener('click', () => {
            this.importGoNext();
        });

        document.getElementById('confirmImportBtn').addEventListener('click', () => {
            this.confirmImport();
        });

        // Settings modal buttons
        document.getElementById('settingsBtn').addEventListener('click', () => {
            this.showSettingsModal();
        });

        document.getElementById('closeSettingsModal').addEventListener('click', () => {
            this.hideSettingsModal();
        });

        document.getElementById('cancelSettings').addEventListener('click', () => {
            this.hideSettingsModal();
        });

        document.getElementById('saveSettings').addEventListener('click', () => {
            this.saveSettings();
        });

        const statisticsBtn = document.getElementById('statisticsBtn');
        if (statisticsBtn) {
            statisticsBtn.addEventListener('click', () => {
                this.showStatisticsModal();
            });
        }

        const closeStatisticsModal = document.getElementById('closeStatisticsModal');
        if (closeStatisticsModal) {
            closeStatisticsModal.addEventListener('click', () => {
                this.hideStatisticsModal();
            });
        }

        const statisticsModal = document.getElementById('statisticsModal');
        if (statisticsModal) {
            statisticsModal.addEventListener('click', (event) => {
                if (event.target === statisticsModal) {
                    this.hideStatisticsModal();
                }
            });
        }

        document.querySelectorAll('#statisticsTable th').forEach(th => {
            th.addEventListener('click', () => {
                const column = th.dataset.column;
                if (column) {
                    this.setStatisticsSort(column);
                }
            });
        });

        const statisticsTable = document.getElementById('statisticsTable');
        if (statisticsTable) {
            statisticsTable.addEventListener('click', (event) => {
                const deleteBtn = event.target.closest('.statistics-delete-btn');
                if (deleteBtn) {
                    event.stopPropagation();
                    this.handleStatisticsDelete(deleteBtn);
                }
            });
        }

        this.setupResizablePanel();
    }

    setupResizablePanel() {
        const resizeHandle = document.querySelector('.resize-handle');
        const rightPanel = document.querySelector('.right-panel');
        let isResizing = false;
        let startX = 0;
        let startWidth = 0;

        resizeHandle.addEventListener('mousedown', (e) => {
            isResizing = true;
            startX = e.clientX;
            startWidth = rightPanel.offsetWidth;
            resizeHandle.classList.add('resizing');
            document.body.style.cursor = 'ew-resize';
            document.body.style.userSelect = 'none';
            e.preventDefault();
        });

        document.addEventListener('mousemove', (e) => {
            if (!isResizing) return;

            const dx = startX - e.clientX;
            const newWidth = Math.max(300, Math.min(800, startWidth + dx));
            rightPanel.style.width = newWidth + 'px';
        });

        document.addEventListener('mouseup', () => {
            if (isResizing) {
                isResizing = false;
                resizeHandle.classList.remove('resizing');
                document.body.style.cursor = '';
                document.body.style.userSelect = '';
            }
        });
    }

    async showLogin() {
        document.getElementById('loginPage').style.display = 'flex';
            document.getElementById('app').style.display = 'none';

        // Reload URI history to get latest
            await this.loadUriHistory();

        // Setup URI input based on history
            this.setupUriInput();

        // Autofocus logic
        const loginInput = document.getElementById("username");
            const passwordInput = document.getElementById("password");

        setTimeout(() => {
            if (loginInput.value.trim() === "") {
                loginInput.focus();
            } else {
                passwordInput.focus();
            }
        }, 50);
    }

    async loadUriHistory() {
        try {
            const response = await fetch('/api/uri-history', {
                credentials: 'include'
            });

            if (response.ok) {
                const data = await response.json();
                this.uriHistory = data.uris || [];
            } else {
                this.uriHistory = [];
            }
        } catch (error) {
            console.error('Error loading URI history:', error);
            this.uriHistory = [];
        }
    }

    setupUriInput() {
        const uriSelect = document.getElementById('uriSelect');
        const uriInput = document.getElementById('uriInput');

        if (this.uriHistory.length === 0) {
            // No history - show input field
            uriSelect.style.display = 'none';
            uriInput.style.display = 'block';
            uriInput.value = '';
            uriInput.required = true;
        } else {
            // Has history - show dropdown
            uriSelect.innerHTML = '';

            // Add URIs from history (already sorted by last used)
            this.uriHistory.forEach(uri => {
                const option = document.createElement('option');
                option.value = uri;
                option.textContent = uri;
                uriSelect.appendChild(option);
            });

            // Add "Provide another instance..." option
            const customOption = document.createElement('option');
            customOption.value = '__custom__';
            customOption.textContent = 'Provide another instance...';
            uriSelect.appendChild(customOption);

            // Show dropdown, hide input
            uriSelect.style.display = 'block';
            uriInput.style.display = 'none';
            uriInput.value = this.uriHistory[0]; // Set first URI as default
            uriInput.required = true;
        }
    }

    showApp(username) {
        document.getElementById('loginPage').style.display = 'none';
        document.getElementById('app').style.display = 'flex';
        document.getElementById('userInfo').textContent = `Logged in as: ${username}`;
    }

    async login() {
    const username = document.getElementById('username').value;
    const password = document.getElementById('password').value;
    let uri = document.getElementById('uriInput').value.trim();
    const errorDiv = document.getElementById('loginError');
    const loginBtn = document.getElementById('loginBtn');

    if (uri.endsWith('/')) uri = uri.slice(0, -1);

    errorDiv.style.display = 'none';
    loginBtn.disabled = true;
    loginBtn.textContent = 'Logging in...';

    try {
            const response = await fetch('/api/login', {
                method: 'POST',
                credentials: 'include',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ username, password, uri })
            });

            const data = await response.json();

            if (!response.ok) {
                errorDiv.textContent = data.error || 'Login failed';
                errorDiv.style.display = 'block';
                return;
            }

            // Start token refresh
            this.startTokenRefresh(data.refresh_token);

            // Reload URIs
            await this.loadUriHistory();

            // Show UI
            this.showApp(username);
            this.initWebSocket();
            await this.loadChannels();

        } catch (err) {
            errorDiv.textContent = 'Connection error. Please try again.';
            errorDiv.style.display = 'block';
        } finally {
            loginBtn.disabled = false;
            loginBtn.textContent = 'Login';
            this.clearOutput();
        }
    }

    async logout() {
        if (this.isProcessing) {
            const confirmed = window.confirm(
                'A task is currently running in the background.\n\n' +
                'It will continue even after logout.\n\n' +
                'You can log back in to check on it.\n\n' +
                'Continue with logout?'
            );

            if (!confirmed) {
                if (this.socket) {
                    this.initWebSocket();
                }
                return;
            }
        }

        try {
            // Stop token refresh
            this.stopTokenRefresh();

            await fetch('/api/logout', {
                method: 'POST',
                credentials: 'include'
            });

            this.channels = [];
            this.selectedChannels.clear();
            this.expandedChannels.clear();
            this.channelStreams = {};
            this.currentTaskId = null;
            this.showLogin();
        } catch (error) {
            console.error('Logout error:', error);
        }
    }

    async loadChannels() {
        const tbody = document.getElementById('channelsBody');
        tbody.innerHTML = '<tr><td colspan="5" class="loading">Loading channels...</td></tr>';

        try {
            const response = await this.apiFetch('/api/channels', {
                credentials: 'include'
            });
            const data = await response.json();

            if (response.ok) {
                this.channels = data.channels;

                // Reload streams for expanded channels
                const expandedChannelIds = Array.from(this.expandedChannels);
                if (expandedChannelIds.length > 0) {
                    // Clear cache for expanded channels so they get fresh data
                    for (const channelId of expandedChannelIds) {
                        delete this.channelStreams[channelId];
                    }

                    // Reload streams for each expanded channel
                    await Promise.all(
                        expandedChannelIds.map(channelId => this.loadChannelStreams(channelId))
                    );
                }

                this.renderChannels();
                const searchFilter = document.getElementById('searchInput').value;
                this.filterChannels(searchFilter)
                this.addOutput(`📊 Loaded ${this.channels.length} channels`, 'success');
            } else if (response.status === 401 || data.expired) {
                tbody.innerHTML = '<tr><td colspan="5" class="loading">Session expired</td></tr>';
                this.addOutput('⚠️ Session expired. Please login again.', 'warning');
                this.handleSessionExpired();
            } else {
                tbody.innerHTML = '<tr><td colspan="5" class="loading">Error loading channels</td></tr>';
                this.addOutput('❌ Error loading channels: ' + data.error, 'error');
            }
        } catch (error) {
            tbody.innerHTML = '<tr><td colspan="5" class="loading">Error loading channels</td></tr>';
            this.addOutput('❌ Connection error while loading channels', 'error');
            console.error('Error loading channels:', error);
        }
    }

    handleSessionExpired() {
        this.stopOutputPolling();
        this.stopTokenRefresh();

        if (this.socket) {
            this.socket.disconnect();
            this.socket = null;
        }

        this.channels = [];
        this.selectedChannels.clear();
        this.expandedChannels.clear();
        this.channelStreams = {};
        this.showLogin();

        const errorDiv = document.getElementById('loginError');
        errorDiv.textContent = 'Your session has expired. Please login again.';
        errorDiv.style.display = 'block';
    }

    formatLastTest(lastTested) {
        if (!lastTested) {
            return '<span class="last-test never">Never tested</span>';
        }

        try {
            const cleaned = lastTested.replace(/(\.\d{3})\d+$/, "$1") + "Z";
            const testDate = new Date(cleaned);
            const now = new Date();
            const daysDiff = (now - testDate) / (1000 * 60 * 60 * 24);

            let colorClass = 'red';
            if (daysDiff <= 5) {
                colorClass = 'green';
            } else if (daysDiff <= 14) {
                colorClass = 'yellow';
            }

            const timeAgo = this.getTimeAgo(testDate);

            return `<span class="last-test ${colorClass}">${timeAgo}</span>`;
        } catch (e) {
            return '<span class="last-test never">Invalid date</span>';
        }
    }

    getTimeAgo(date) {
        const now = new Date();
        const seconds = Math.floor((now - date) / 1000);

        if (seconds < 60) return 'Just now';

        const minutes = Math.floor(seconds / 60);
        if (minutes < 60) return `${minutes}m ago`;

        const hours = Math.floor(minutes / 60);
        if (hours < 24) return `${hours}h ago`;

        const days = Math.floor(hours / 24);
        if (days < 30) return `${days}d ago`;

        const months = Math.floor(days / 30);
        if (months < 12) return `${months}mo ago`;

        const years = Math.floor(months / 12);
        return `${years}y ago`;
    }

    async toggleChannelExpansion(channelId) {
        const channel = this.channels.find(ch => ch.id === channelId);
        if (!channel) return;

        if (this.expandedChannels.has(channelId)) {
            this.expandedChannels.delete(channelId);
            this.renderChannels();

            const searchFilter = document.getElementById('searchInput').value;
            this.filterChannels(searchFilter)
        } else {
            this.expandedChannels.add(channelId);

            if (!this.channelStreams[channelId]) {
                await this.loadChannelStreams(channelId);
            }

            this.renderChannels();

            const searchFilter = document.getElementById('searchInput').value;
            this.filterChannels(searchFilter)
        }
    }

    async loadChannelStreams(channelId) {
        try {
            const response = await fetch(`/api/channels/${channelId}/streams`, {
                credentials: 'include'
            });

            if (response.ok) {
                const data = await response.json();
                this.channelStreams[channelId] = data.streams;
            } else {
                console.error('Failed to load channel streams');
                this.channelStreams[channelId] = [];
            }
        } catch (error) {
            console.error('Error loading channel streams:', error);
            this.channelStreams[channelId] = [];
        }
    }

    renderChannels(filteredChannels = null) {
        const tbody = document.getElementById('channelsBody');
        const channelsToRender = filteredChannels || this.getFilteredAndSortedChannels();

        if (channelsToRender.length === 0) {
            tbody.innerHTML = '<tr><td colspan="5" class="loading">No channels found</td></tr>';
            return;
        }

        let html = '';

        channelsToRender.forEach(channel => {
            const isSelected = this.selectedChannels.has(channel.name);
            const isExpanded = this.expandedChannels.has(channel.id);
            const expandIcon = isExpanded ? '-' : '+';

            html += `
                <tr data-channel-name="${channel.name}" data-channel-id="${channel.id}" class="${isSelected ? 'selected' : ''}">
                    <td>
                        <input type="checkbox"
                               class="channel-checkbox"
                               data-channel-name="${channel.name}"
                               ${isSelected ? 'checked' : ''}>
                    </td>
                    <td>
                        <button class="expand-btn" data-channel-id="${channel.id}" title="Show/hide streams">
                            ${expandIcon}
                        </button>
                    </td>
                    <td>${channel.number}</td>
                    <td>${this.escapeHtml(channel.name)}</td>
                    <td>${channel.stream_count}</td>
                    <td class="last-test-cell">${this.formatLastTest(channel.last_tested)}</td>
                </tr>
            `;

            if (isExpanded) {
                const streams = this.channelStreams[channel.id] || [];
                if (streams.length === 0) {
                    html += `
                        <tr class="streams-row" data-channel-id="${channel.id}">
                            <td colspan="6" class="streams-container">
                                <div class="loading-streams">Loading streams...</div>
                            </td>
                        </tr>
                    `;
                } else {
                    html += `
                        <tr class="streams-row" data-channel-id="${channel.id}">
                            <td colspan="6" class="streams-container">
                                ${this.renderStreams(streams)}
                            </td>
                        </tr>
                    `;
                }
            }
        });

        tbody.innerHTML = html;

        tbody.querySelectorAll('tr[data-channel-name]').forEach(row => {
            row.addEventListener('click', (e) => {
                if (e.target.type !== 'checkbox' && !e.target.classList.contains('expand-btn')) {
                    const checkbox = row.querySelector('.channel-checkbox');
                    checkbox.checked = !checkbox.checked;
                    this.toggleChannel(checkbox.dataset.channelName, checkbox.checked);
                }
            });
        });

        tbody.querySelectorAll('.channel-checkbox').forEach(checkbox => {
            checkbox.addEventListener('change', (e) => {
                e.stopPropagation();
                this.toggleChannel(e.target.dataset.channelName, e.target.checked);
            });
        });

        tbody.querySelectorAll('.expand-btn').forEach(btn => {
            btn.addEventListener('click', (e) => {
                e.stopPropagation();
                const channelId = parseInt(btn.dataset.channelId);
                this.toggleChannelExpansion(channelId);
            });
        });

        this.updateSelectionCount();
    }

    renderStreams(streams) {
        if (!streams || streams.length === 0) {
            return '<div class="no-streams">No streams found</div>';
        }

        let html = '<div class="streams-list">';

        streams.forEach((stream, index) => {
            const testResult = stream.test_result;
            let resultBadge = '';

            if (testResult) {
                const status = testResult.status || 'unknown';
                const score = testResult.score !== undefined ? testResult.score.toFixed(1) : 'N/A';
                const statusClass =
                    score < 50 ? 'error' :
                    score < 75 ? 'warning' :
                    'success';

                // Create detailed tooltip content
                const tooltipContent = this.createTooltipContent(testResult);
                const tooltipHtml = tooltipContent ? `data-tooltip="${this.escapeHtml(tooltipContent)}"` : '';

                resultBadge = `<span class="test-badge ${statusClass} tooltip-trigger" ${tooltipHtml}>${score}</span>`;
            } else {
                resultBadge = '<span class="test-badge no-test">Not tested</span>';
            }

            html += `
                <div class="stream-item">
                    <span class="stream-position">${index + 1}.</span>
                    <span class="stream-url">${this.escapeHtml(stream.url)}</span>
                    ${resultBadge}
                </div>
            `;
        });

        html += '</div>';
        return html;
    }

    createTooltipContent(testResult) {
        if (!testResult) return null;

        const details = [];

        // Resolution
        if (testResult.resolution) {
            details.push(`Resolution: ${testResult.resolution}`);
        }

        // Codec
        if (testResult.codec) {
            details.push(`Codec: ${testResult.codec}`);
        }

        // FPS
        if (testResult.framerate !== undefined && testResult.framerate !== null) {
            details.push(`FPS: ${testResult.framerate}`);
        }

        // Bitrate
        if (testResult.avg_bitrate_kbps !== undefined && testResult.avg_bitrate_kbps !== null && testResult.avg_bitrate_kbps > 0) {
            const bitrateMbps = (testResult.avg_bitrate_kbps / 1000).toFixed(1);
            details.push(`Bitrate: ${testResult.avg_bitrate_kbps.toFixed(0)} kbps (${bitrateMbps} Mbps)`);
        }

        // Speed
        if (testResult.last_speed !== undefined && testResult.last_speed !== null) {
            details.push(`Speed: ${testResult.last_speed}x`);
        }

        // Status
        if (testResult.status) {
            details.push(`Status: ${testResult.status}`);
        }

        // Additional issues
        if (testResult.black_screen) {
            details.push('⚠️ Black screen detected');
        }

        if (testResult.has_stutters && testResult.stutter_count > 0) {
            details.push(`⚠️ Stutters: ${testResult.stutter_count}`);
            if (testResult.max_stutter_duration > 0) {
                details.push(`   Max stutter: ${testResult.max_stutter_duration}s`);
            }
        }

        if (testResult.dropped_frames > 0) {
            details.push(`⚠️ Dropped frames: ${testResult.dropped_frames}`);
        }

        return details.length > 0 ? details.join('\n') : null;
    }

    toggleChannel(channelName, selected) {
        if (selected) {
            this.selectedChannels.add(channelName);
        } else {
            this.selectedChannels.delete(channelName);
        }

        const row = document.querySelector(`tr[data-channel-name="${channelName}"]`);
        if (row) {
            if (selected) {
                row.classList.add('selected');
            } else {
                row.classList.remove('selected');
            }
        }

        this.updateSelectionCount();
    }

    selectAll() {
        const visibleChannels = Array.from(document.querySelectorAll('#channelsBody tr[data-channel-name]'));

        visibleChannels.forEach(row => {
            const channelName = row.dataset.channelName;
            this.selectedChannels.add(channelName);
            row.classList.add('selected');


            const checkbox = row.querySelector('.channel-checkbox');
            if (checkbox) checkbox.checked = true;
        });

        document.getElementById('selectAllCheckbox').checked = true;
        this.updateSelectionCount();
    }

    deselectAll() {
        this.selectedChannels.clear();

        document.querySelectorAll('#channelsBody tr[data-channel-name]').forEach(row => {
            row.classList.remove('selected');
            const checkbox = row.querySelector('.channel-checkbox');
            if (checkbox) checkbox.checked = false;
        });

        document.getElementById('selectAllCheckbox').checked = false;
        this.updateSelectionCount();
    }

    updateSelectionCount() {
        const count = this.selectedChannels.size;
        document.getElementById('selectionCount').textContent = `${count} channels selected`;
        document.getElementById('processBtn').disabled = count === 0 || this.isProcessing;
    }

    filterChannels(searchTerm) {
        if (!searchTerm) {
            this.renderChannels();
            return;
        }

        const filtered = this.channels.filter(channel =>
            channel.name.toLowerCase().includes(searchTerm.toLowerCase())
        );

        this.renderChannels(filtered);
    }

    async startProcessing() {
        if (this.selectedChannels.size === 0) {
            alert('Please select at least one channel');
            return;
        }

        const channelNames = Array.from(this.selectedChannels);

        this.clearOutput();
        this.addOutput(`🚀 Starting processing for ${channelNames.length} channels...`, 'info');
        this.addOutput('', 'info');

        this.isProcessing = true;
        this.updateProcessingUI(true);

        if (this.socket && this.socket.connected) {
            this.socket.emit('test_and_reorder', { channels: channelNames });
        } else {
            this.addOutput('❌ WebSocket not connected. Please refresh the page.', 'error');
            this.isProcessing = false;
            this.updateProcessingUI(false);
        }
    }

    stopProcessing() {
        if (!this.currentTaskId) return;

        if (confirm('Are you sure you want to stop the current task?')) {
            this.socket.emit('stop_task', { task_id: this.currentTaskId });
            document.getElementById('stopBtn').disabled = true;
            document.getElementById('stopBtn').textContent = '⛔ Stopping...';
        }
    }

    async startCleanup() {
        if (this.isProcessing) {
            this.addOutput('⚠️ Please wait for current task to finish', 'warning');
            return;
        }

        // Show modal and fetch stats
        this.showCleanupModal();
    }

    async showCleanupModal() {
        const modal = document.getElementById('cleanupModal');
        const loading = document.getElementById('cleanupLoading');
        const stats = document.getElementById('cleanupStats');
        const warning = document.getElementById('cleanupWarning');
        const noStreams = document.getElementById('cleanupNoStreams');
        const confirmBtn = document.getElementById('confirmCleanup');

        // Show modal with loading state
        modal.style.display = 'flex';
        loading.style.display = 'block';
        stats.style.display = 'none';
        warning.style.display = 'none';
        noStreams.style.display = 'none';
        confirmBtn.style.display = 'none';

        try {
            // Fetch unused streams info
            const response = await this.apiFetch('/api/unused-streams-info', {
                credentials: 'include'
            });

            if (!response.ok) {
                throw new Error('Failed to fetch stream information');
            }

            const data = await response.json();
            const info = data.info;

            // Hide loading
            loading.style.display = 'none';

            // Store for later use
            this.unusedStreamIds = info.unused_ids;

            if (info.unused_count === 0) {
                // No unused streams
                noStreams.style.display = 'block';
            } else {
                // Show stats
                document.getElementById('totalStreams').textContent = info.total_streams.toLocaleString();
                document.getElementById('assignedStreams').textContent = info.assigned_streams.toLocaleString();
                document.getElementById('unusedStreams').textContent = info.unused_count.toLocaleString();
                document.getElementById('remainingStreams').textContent = info.assigned_streams.toLocaleString();
                document.getElementById('deleteCount').textContent = info.unused_count.toLocaleString();
                document.getElementById('deleteCountBtn').textContent = info.unused_count.toLocaleString();

                stats.style.display = 'grid';
                warning.style.display = 'flex';
                confirmBtn.style.display = 'inline-flex';
            }
        } catch (error) {
            console.error('Error fetching stream info:', error);
            this.addOutput('❌ Error fetching stream information', 'error');
            this.hideCleanupModal();
        }
    }

    hideCleanupModal() {
        document.getElementById('cleanupModal').style.display = 'none';
    }

    async showMappingModal() {
        if (this.isProcessing) {
            this.addOutput('⏳ Please wait for current task to finish', 'warning');
            return;
        }

        const modal = document.getElementById('mappingModal');
        const loading = document.getElementById('mappingLoading');
        const accounts = document.getElementById('mappingAccounts');
        const noAccounts = document.getElementById('mappingNoAccounts');
        const accountsGrid = document.getElementById('accountsGrid');

        // Show modal with loading state
        modal.style.display = 'flex';
        loading.style.display = 'block';
        accounts.style.display = 'none';
        noAccounts.style.display = 'none';

        try {
            // Fetch XC accounts
            const response = await this.apiFetch('/api/accounts/xc', {
                credentials: 'include'
            });

            if (!response.ok) {
                throw new Error('Failed to fetch accounts');
            }

            const data = await response.json();
            const xcAccounts = data.accounts;

            // Hide loading
            loading.style.display = 'none';

            if (xcAccounts.length === 0) {
                // No accounts
                noAccounts.style.display = 'block';
            } else {
                // Show accounts grid
                accountsGrid.innerHTML = '';

                xcAccounts.forEach(account => {
                    const btn = document.createElement('button');
                    btn.className = 'account-btn';
                    btn.innerHTML = `
                        <span class="account-icon">📡</span>
                        <span>${this.escapeHtml(account.name)}</span>
                    `;
                    btn.addEventListener('click', () => {
                        this.generateMapping(account.id, account.name);
                    });
                    accountsGrid.appendChild(btn);
                });

                accounts.style.display = 'block';
            }
        } catch (error) {
            console.error('Error fetching accounts:', error);
            this.addOutput('❌ Error fetching accounts', 'error');
            this.hideMappingModal();
        }
    }

    hideMappingModal() {
        document.getElementById('mappingModal').style.display = 'none';
    }

    async generateMapping(accountId, accountName) {
        this.hideMappingModal();
        this.addOutput(`🔄 Generating mapping for account: ${accountName}...`, 'info');

        try {
            const response = await fetch(`/api/mappings/generate/${accountId}`, {
                method: 'POST',
                credentials: 'include'
            });

            if (!response.ok) {
                const data = await response.json();
                throw new Error(data.error || 'Failed to generate mapping');
            }

            const data = await response.json();
            const mapping = data.mapping;

            // Count totals
            const totalChannels = mapping.mappings.length;
            const totalStreams = mapping.mappings.reduce((sum, m) => sum + m.streams.length, 0);

            this.addOutput(`✅ Generated mapping for ${accountName}:`, 'success');
            this.addOutput(`   📊 ${totalChannels} channels`, 'info');
            this.addOutput(`   🎬 ${totalStreams} streams`, 'info');

            // Download the JSON file
            const jsonStr = JSON.stringify(mapping, null, 2);
            const blob = new Blob([jsonStr], { type: 'application/json' });
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = `${accountName.replace(/[^a-z0-9]/gi, '_')}_mapping.json`;
            document.body.appendChild(a);
            a.click();
            document.body.removeChild(a);
            URL.revokeObjectURL(url);

            this.addOutput(`💾 Mapping file downloaded and saved to database`, 'success');
        } catch (error) {
            console.error('Error generating mapping:', error);
            this.addOutput(`❌ Error generating mapping: ${error.message}`, 'error');
        }
    }

    // Import Modal Methods
    showImportModal() {
        if (this.isProcessing) {
            this.addOutput('⏳ Please wait for current task to finish', 'warning');
            return;
        }

        // Reset state
        this.importState = {
            currentStep: 1,
            selectedMapping: null,
            selectedAccount: null
        };

        // Show modal at step 1
        const modal = document.getElementById('importModal');
        modal.style.display = 'flex';

        this.showSavedMappingsList()

        this.showImportStep(1);
        this.updateImportButtons();
    }

    hideImportModal() {
        document.getElementById('importModal').style.display = 'none';
        this.importState = null;
    }

    showImportStep(stepNumber) {
        // Hide all steps
        for (let i = 1; i <= 3; i++) {
            document.getElementById(`importStep${i}`).style.display = 'none';
        }

        // Show selected step
        document.getElementById(`importStep${stepNumber}`).style.display = 'block';
        this.importState.currentStep = stepNumber;

        // Load data for step if needed
        if (stepNumber === 2 && !this.importAccountsLoaded) {
            this.loadImportAccounts();
        }
    }

    updateImportButtons() {
        const step = this.importState.currentStep;
        const backBtn = document.getElementById('importBackBtn');
        const nextBtn = document.getElementById('importNextBtn');
        const confirmBtn = document.getElementById('confirmImportBtn');

        // Back button
        backBtn.style.display = step > 1 ? 'inline-block' : 'none';

        // Next button (show on step 1 if mapping selected, step 2 if account selected)
        if (step === 1) {
            nextBtn.style.display = this.importState.selectedMapping ? 'inline-block' : 'none';
            nextBtn.textContent = 'Next';
        } else if (step === 2) {
            nextBtn.style.display = this.importState.selectedAccount ? 'inline-block' : 'none';
            nextBtn.textContent = 'Next';
        } else {
            nextBtn.style.display = 'none';
        }

        // Confirm button (only on step 3)
        confirmBtn.style.display = step === 3 ? 'inline-block' : 'none';
    }

    async handleMappingFileUpload(event) {
        const file = event.target.files[0];
        if (!file) return;

        try {
            const text = await file.text();
            const mapping = JSON.parse(text);

            // Validate mapping structure
            if (!mapping.mappings || !Array.isArray(mapping.mappings)) {
                throw new Error('Invalid mapping file format');
            }

            this.selectMapping(mapping, file.name);
        } catch (error) {
            alert(`Error reading mapping file: ${error.message}`);
        }

        // Reset file input
        event.target.value = '';
    }

    async showSavedMappingsList() {
        const listDiv = document.getElementById('savedMappingsList');
        const gridDiv = document.getElementById('savedMappingsGrid');

        listDiv.style.display = 'block';

        // Force clear the grid and reset styles
        gridDiv.innerHTML = '';
        gridDiv.style.display = 'block';
        gridDiv.style.flexDirection = '';
        gridDiv.style.gap = '';

        // Show loading
        gridDiv.innerHTML = '<div class="import-loading"><div class="spinner"></div><p>Loading saved mappings...</p></div>';

        try {
            // Add cache buster to force fresh data
            const cacheBuster = Date.now();
            const response = await this.apiFetch(`/api/saved-mappings?_=${cacheBuster}`, {
                credentials: 'include',
                cache: 'no-cache'
            });

            if (!response.ok) {
                throw new Error('Failed to load saved mappings');
            }

            const data = await response.json();
            const mappings = data.mappings;

            console.log('Fetched mappings from API:', mappings.length, mappings);

            if (mappings.length === 0) {
                gridDiv.innerHTML = '<p style="color: var(--text-secondary); padding: 20px; text-align: center;">No saved mappings found</p>';
                return;
            }

            // Change grid to display as list for mappings with delete buttons
            gridDiv.style.display = 'flex';
            gridDiv.style.flexDirection = 'column';
            gridDiv.style.gap = '8px';

            // Force clear again before rendering
            gridDiv.innerHTML = '';

            // Render saved mappings with delete buttons
            mappings.forEach(mapping => {
                const container = document.createElement('div');
                container.className = 'saved-mapping-row';

                const btn = document.createElement('button');
                btn.className = 'saved-mapping-btn';

                btn.innerHTML = `
                    <span class="mapping-btn-name">${this.escapeHtml(mapping.service)}</span>
                    <span class="mapping-btn-stats">${mapping.channel_count || 0} channels, ${mapping.stream_count || 0} streams</span>
                `;

                btn.addEventListener('click', () => {
                    this.selectMapping(mapping, mapping.service);
                });

                const deleteBtn = document.createElement('button');
                deleteBtn.className = 'btn-icon danger';
                deleteBtn.innerHTML = '🗑️';
                deleteBtn.title = 'Delete mapping';

                deleteBtn.addEventListener('click', async (e) => {
                    e.stopPropagation();
                    await this.deleteSavedMappingFromImport(mapping.account_id);
                });

                container.appendChild(btn);
                container.appendChild(deleteBtn);
                gridDiv.appendChild(container);
            });

        } catch (error) {
            console.error('Error loading saved mappings:', error);
            gridDiv.innerHTML = '<p style="color: var(--accent-danger); padding: 20px;">Error loading mappings</p>';
        }
    }

    async deleteSavedMappingFromImport(accountId) {
        if (!confirm('Are you sure you want to delete this saved mapping? This cannot be undone.')) {
            return;
        }

        try {
            const res = await this.apiFetch(`/api/saved-mappings/${accountId}`, {
                method: 'DELETE'
            });

            if (!res.ok) throw new Error('Failed to delete mapping');

            // Refresh the list
            await this.showSavedMappingsList();
            this.showOutput(`✅ Deleted saved mapping for account ${accountId}`, 'success');
        } catch (error) {
            console.error('Error deleting mapping:', error);
            this.showOutput(`❌ Failed to delete mapping: ${error.message}`, 'error');
        }
    }

    selectMapping(mapping, displayName) {
        this.importState.selectedMapping = mapping;

        // Hide source options and saved list
        document.querySelector('.import-source-options').style.display = 'none';
        document.getElementById('savedMappingsList').style.display = 'none';

        // Show preview
        const preview = document.getElementById('selectedMappingPreview');
        preview.style.display = 'block';

        const totalStreams = mapping.mappings.reduce((sum, m) => sum + m.streams.length, 0);

        document.getElementById('selectedMappingName').textContent = displayName;
        document.getElementById('selectedMappingChannels').textContent = mapping.mappings.length;
        document.getElementById('selectedMappingStreams').textContent = totalStreams;

        this.updateImportButtons();
    }

    resetImportStep1() {
        this.importState.selectedMapping = null;

        // Show source options again
        document.querySelector('.import-source-options').style.display = 'flex';
        document.getElementById('savedMappingsList').style.display = 'none';
        document.getElementById('selectedMappingPreview').style.display = 'none';

        this.updateImportButtons();
    }

    async loadImportAccounts() {
        const loadingDiv = document.getElementById('importAccountsLoading');
        const gridDiv = document.getElementById('importAccountsGrid');
        const noAccountsDiv = document.getElementById('importNoAccounts');

        loadingDiv.style.display = 'block';
        gridDiv.style.display = 'none';
        noAccountsDiv.style.display = 'none';

        try {
            const response = await this.apiFetch('/api/accounts/xc', {
                credentials: 'include'
            });

            if (!response.ok) {
                throw new Error('Failed to load accounts');
            }

            const data = await response.json();
            const accounts = data.accounts;

            loadingDiv.style.display = 'none';

            if (accounts.length === 0) {
                noAccountsDiv.style.display = 'block';
                return;
            }

            // Render accounts
            gridDiv.innerHTML = '';
            accounts.forEach(account => {
                const btn = document.createElement('button');
                btn.className = 'account-btn';
                btn.innerHTML = `
                    <span class="account-icon">📡</span>
                    <span>${this.escapeHtml(account.name)}</span>
                `;
                btn.addEventListener('click', () => {
                    this.selectImportAccount(account);
                });
                gridDiv.appendChild(btn);
            });

            gridDiv.style.display = 'grid';
            this.importAccountsLoaded = true;

        } catch (error) {
            console.error('Error loading accounts:', error);
            loadingDiv.style.display = 'none';
            noAccountsDiv.style.display = 'block';
        }
    }

    selectImportAccount(account) {
        this.importState.selectedAccount = account;
        this.updateImportButtons();

        // Auto-advance to step 3
        setTimeout(() => this.importGoNext(), 200);
    }

    importGoBack() {
        if (this.importState.currentStep > 1) {
            this.showImportStep(this.importState.currentStep - 1);
            this.updateImportButtons();
        }
    }

    importGoNext() {
        if (this.importState.currentStep < 3) {
            const nextStep = this.importState.currentStep + 1;
            this.showImportStep(nextStep);

            // Update confirmation summary on step 3
            if (nextStep === 3) {
                const mapping = this.importState.selectedMapping;
                const account = this.importState.selectedAccount;
                const totalStreams = mapping.mappings.reduce((sum, m) => sum + m.streams.length, 0);

                document.getElementById('confirmMappingName').textContent = mapping.service || 'Uploaded mapping';
                document.getElementById('confirmAccountName').textContent = account.name;
                document.getElementById('confirmChannelCount').textContent = mapping.mappings.length;
                document.getElementById('confirmStreamCount').textContent = totalStreams;
            }

            this.updateImportButtons();
        }
    }

    async confirmImport() {
        const mapping = this.importState.selectedMapping;
        const account = this.importState.selectedAccount;

        this.hideImportModal();
        this.clearOutput();

        this.addOutput('🔥 Starting stream import...', 'info');
        this.addOutput(`Mapping: ${mapping.service || 'Uploaded mapping'}`, 'info');
        this.addOutput(`Target Account: ${account.name}`, 'info');
        this.addOutput('', 'info');

        // Set processing state
        this.isProcessing = true;
        this.updateProcessingUI(true);

        try {
            const response = await this.apiFetch('/api/mappings/import', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json'
                },
                credentials: 'include',
                body: JSON.stringify({
                    mapping: mapping,
                    target_account_id: account.id
                })
            });

            if (!response.ok) {
                const data = await response.json();
                throw new Error(data.error || 'Import failed');
            }

            const data = await response.json();

            if (data.task_id) {
                // Background task started
                this.currentTaskId = data.task_id;
                // this.startOutputPolling(data.task_id);
                this.addOutput(`📋 Task started: ${data.task_id}`, 'info');
                this.addOutput('Note: Import will continue even if you close the browser.\n', 'info');
            } else {
                // Should not happen with new implementation, but handle gracefully
                throw new Error('No task ID returned from server');
            }

        } catch (error) {
            console.error('Error starting import:', error);
            this.addOutput(`\n❌ Error starting import: ${error.message}`, 'error');
            this.isProcessing = false;
            this.updateProcessingUI(false);
        }
    }

    confirmCleanup() {
        if (!this.unusedStreamIds || this.unusedStreamIds.length === 0) {
            return;
        }

        // Hide modal
        this.hideCleanupModal();

        // Start processing
        this.isProcessing = true;
        this.updateProcessingUI(true);

        // Clear output
        this.clearOutput();

        // Send to server
        this.addOutput(`⚠️ Starting removal of ${this.unusedStreamIds.length} unused streams...\n`, 'info');
        this.socket.emit('remove_unused_streams', {
            unused_stream_ids: this.unusedStreamIds
        });
    }

    updateProcessingUI(processing) {
        const processBtn = document.getElementById('processBtn');
        const stopBtn = document.getElementById('stopBtn');
        const cleanupBtn = document.getElementById('cleanupBtn');
        const processingStatus = document.getElementById('processingStatus');
        const mappingBtn = document.getElementById('mappingBtn');
        const importBtn = document.getElementById('importBtn');

        if (processing) {
            processBtn.style.display = 'none';
            stopBtn.style.display = 'block';

            cleanupBtn.disabled = true;
            mappingBtn.disabled = true;
            importBtn.disabled = true;

            processingStatus.style.display = 'flex';
        } else {
            processBtn.style.display = 'block';
            stopBtn.style.display = 'none';

            cleanupBtn.disabled = false;
            mappingBtn.disabled = false;
            importBtn.disabled = false;

            processingStatus.style.display = 'none';
            processBtn.disabled = false;
            stopBtn.disabled = false;
            stopBtn.textContent = '⛔ STOP Processing';
        }
    }

    addOutput(message, type = '') {
        const console = document.getElementById('outputConsole');
        const line = document.createElement('div');
        line.className = `output-line ${type}`;
        line.textContent = message;
        console.appendChild(line);
        console.scrollTop = console.scrollHeight;
    }

    clearOutput() {
        const console = document.getElementById('outputConsole');
        console.innerHTML = '<div class="output-line"></div>';
    }

    escapeHtml(text) {
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }

    sortChannels(column) {
        // Toggle direction if clicking same column
        if (this.currentSort.column === column) {
            this.currentSort.direction = this.currentSort.direction === 'asc' ? 'desc' : 'asc';
        } else {
            this.currentSort.column = column;
            this.currentSort.direction = 'asc';
        }

        // Update header indicators
        this.updateSortIndicators();

        this.renderChannels();
    }

    updateSortIndicators() {
        // Update all sortable headers
        const headers = {
            'number': 'sortByNumber',
            'name': 'sortByName',
            'streams': 'sortByStreams',
            'lastTest': 'sortByLastTest'
        };

        Object.entries(headers).forEach(([column, headerId]) => {
            const header = document.getElementById(headerId);
            if (!header) return;

            const span = header.querySelector('span');
            if (!span) return;

            // Get original text without indicator
            let text = span.textContent.replace(/[▲▼]/g, '').trim();

            // Add indicator if this is the active sort column
            if (this.currentSort.column === column) {
                const indicator = this.currentSort.direction === 'asc' ? ' ▲' : ' ▼';
                span.textContent = text + indicator;
            } else {
                span.textContent = text;
            }
        });
    }

    getFilteredAndSortedChannels() {
        let filtered = [...this.channels];

        // Apply last test filter
        if (this.currentFilter !== 'all') {
            filtered = filtered.filter(channel => {
                const lastTested = channel.last_tested;

                // Never tested
                if (this.currentFilter === 'never') {
                    return !lastTested;
                }

                // For all other filters we need a date
                if (!lastTested) return false;

                // Normalize date once
                const testDate = new Date(lastTested.replace(/(\.\d{3})\d+$/, "$1") + "Z");
                const daysDiff = (new Date() - testDate) / (1000 * 60 * 60 * 24);

                if (this.currentFilter === 'last5days') {
                    // 0â€“5 days
                    return daysDiff < 5;
                } else if (this.currentFilter === 'last14days') {
                    // >5 and <=14 days
                    return daysDiff >= 5 && daysDiff <= 14;
                } else if (this.currentFilter === 'ever') {
                    // >14 days (your "> 14 days" button)
                    return daysDiff > 14;
                }

                return true;
            });
        }

        // Apply sorting
        if (this.currentSort.column) {
            filtered.sort((a, b) => {
                let aVal, bVal;

                if (this.currentSort.column === 'number') {
                    aVal = a.number;
                    bVal = b.number;
                } else if (this.currentSort.column === 'name') {
                    aVal = a.name.toLowerCase();
                    bVal = b.name.toLowerCase();
                } else if (this.currentSort.column === 'streams') {
                    aVal = a.stream_count;
                    bVal = b.stream_count;
                } else if (this.currentSort.column === 'lastTest') {
                    // Handle null/undefined dates
                    if (!a.last_tested && !b.last_tested) return 0;
                    if (!a.last_tested) return this.currentSort.direction === 'asc' ? 1 : -1;
                    if (!b.last_tested) return this.currentSort.direction === 'asc' ? -1 : 1;

                    const aDate = new Date(a.last_tested.replace(/(\\.\d{3})\d+$/, "$1") + "Z");
                    const bDate = new Date(b.last_tested.replace(/(\\.\d{3})\d+$/, "$1") + "Z");
                    aVal = aDate.getTime();
                    bVal = bDate.getTime();
                }

                if (aVal < bVal) return this.currentSort.direction === 'asc' ? -1 : 1;
                if (aVal > bVal) return this.currentSort.direction === 'asc' ? 1 : -1;
                return 0;
            });
        }

        return filtered;
    }

    getSortIndicator(column) {
        if (this.currentSort.column !== column) {
            return '';
        }
        return this.currentSort.direction === 'asc' ? ' ▲' : ' ▼';
    }

    async showSettingsModal() {
        const modal = document.getElementById('settingsModal');
        modal.style.display = 'flex';

        await this.loadSettings();
    }

    hideSettingsModal() {
        document.getElementById('settingsModal').style.display = 'none';
    }

    async loadSettings() {
        const res = await this.apiFetch('/api/settings', { credentials: 'include' });
        if (!res.ok) return;

        const data = await res.json();
        const s = data.settings;

        document.getElementById('concurrencyInput').value = s.concurrency;
        document.getElementById('testDurationInput').value = s.test_duration;
    }

    async saveSettings() {
        const concurrency = parseInt(document.getElementById('concurrencyInput').value, 10);
        const testDuration = parseInt(document.getElementById('testDurationInput').value, 10);

        const res = await this.apiFetch('/api/settings', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            credentials: 'include',
            body: JSON.stringify({ concurrency, test_duration: testDuration })
        });

        if (!res.ok) {
            alert("Failed to save settings");
            return;
        }

        this.hideSettingsModal();
    }

    async showStatisticsModal() {
        const modal = document.getElementById('statisticsModal');
        if (!modal) return;
        modal.style.display = 'flex';
        await this.loadStatistics();
    }

    hideStatisticsModal() {
        const modal = document.getElementById('statisticsModal');
        if (modal) {
            modal.style.display = 'none';
        }
    }

    async loadStatistics() {
        const loadingEl = document.getElementById('statisticsLoading');
        const emptyEl = document.getElementById('statisticsEmpty');
        const tableWrapper = document.getElementById('statisticsTableWrapper');
        const metaInfo = document.getElementById('statisticsMetaInfo');

        if (loadingEl) {
            loadingEl.style.display = 'flex';
        }
        if (emptyEl) {
            emptyEl.style.display = 'none';
        }
        if (tableWrapper) {
            tableWrapper.style.display = 'none';
        }

        try {
            const response = await this.apiFetch('/api/statistics/hosts');
            const data = await response.json();

            if (!response.ok) {
                throw new Error(data.error || 'Failed to load statistics');
            }

            if (metaInfo) {
                const summary = data.summary || {};
                if (summary.last_tested_at || summary.stream_count) {
                    const when = summary.last_tested_at ? new Date(summary.last_tested_at).toLocaleString() : 'Unknown date';
                    const channels = summary.channel_count || 0;
                    const streams = summary.stream_count || 0;
                    metaInfo.textContent = `Latest results from ${when} · ${channels} channels · ${streams} streams`;
                } else {
                    metaInfo.textContent = 'No test data available yet.';
                }
            }

            this.statisticsData = data.hosts || [];

            if (!this.statisticsData.length) {
                this.renderStatisticsTable();
                if (emptyEl) {
                    emptyEl.textContent = data.message || 'No statistics available yet.';
                    emptyEl.style.display = 'block';
                }
                return;
            }

            if (emptyEl) {
                emptyEl.style.display = 'none';
            }
            if (tableWrapper) {
                tableWrapper.style.display = 'block';
            }

            this.renderStatisticsTable();
        } catch (error) {
            console.error('Error loading statistics:', error);
            if (emptyEl) {
                emptyEl.textContent = 'Unable to load statistics.';
                emptyEl.style.display = 'block';
            }
            if (metaInfo) {
                metaInfo.textContent = error.message || 'Failed to load statistics.';
            }
        } finally {
            if (loadingEl) {
                loadingEl.style.display = 'none';
            }
        }
    }

    async handleStatisticsDelete(button) {
        const rawAccountId = button.dataset.accountId;
        const parsedAccountId = rawAccountId ? parseInt(rawAccountId, 10) : null;
        const accountId = Number.isNaN(parsedAccountId) ? null : parsedAccountId;
        const rawHost = (button.dataset.host || '').trim();
        const host = rawHost || null;
        const label = button.dataset.label || host || 'this entry';
        const targetLabel = accountId !== null
            ? `account "${label}"`
            : `host "${label}"`;

        if (!confirm(`Delete test history for ${targetLabel}?`)) {
            return;
        }

        const originalText = button.textContent;
        button.disabled = true;
        button.textContent = 'Deleting...';

        try {
            const res = await this.apiFetch('/api/statistics/hosts/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    account_id: accountId,
                    host
                })
            });
            const data = await res.json();

            if (!res.ok || !data.success) {
                throw new Error(data.error || 'Failed to delete history');
            }

            await this.loadStatistics();
        } catch (error) {
            console.error('Error deleting statistics entry:', error);
            alert(error.message || 'Failed to delete statistics entry.');
        } finally {
            button.disabled = false;
            button.textContent = originalText;
        }
    }

    setStatisticsSort(column) {
        if (this.statisticsSort.column === column) {
            this.statisticsSort.direction = this.statisticsSort.direction === 'asc' ? 'desc' : 'asc';
        } else {
            this.statisticsSort = {
                column,
                direction: ['account_name', 'host'].includes(column) ? 'asc' : 'desc'
            };
        }

        this.renderStatisticsTable();
    }

    renderStatisticsTable() {
        const tbody = document.querySelector('#statisticsTable tbody');
        if (!tbody) return;

        if (!this.statisticsData || !this.statisticsData.length) {
            tbody.innerHTML = '';
            this.updateStatisticsSortIndicators();
            return;
        }

        const sorted = [...this.statisticsData];
        const { column, direction } = this.statisticsSort;

        sorted.sort((a, b) => this.compareStatisticsValues(a, b, column, direction));

        tbody.innerHTML = sorted.map(stat => {
            const accountName = stat.account_name || stat.host || 'Unknown account';
            const host = stat.host || 'Unknown host';
            return `
                <tr>
                    <td>
                        <div class="statistics-account-name">${this.escapeHtml(accountName)}</div>
                    </td>
                    <td>
                        <span class="statistics-host">${this.escapeHtml(host)}</span>
                    </td>
                    <td>${this.formatScore(stat.avg_score)}</td>
                    <td>${this.formatBitrate(stat.avg_bitrate_kbps)}</td>
                    <td>${this.formatFramerate(stat.most_common_framerate)}</td>
                    <td>${this.formatSpeed(stat.avg_speed)}</td>
                    <td>${this.formatSpeed(stat.one_percent_low_speed)}</td>
                    <td>${stat.broken_streams || 0}</td>
                    <td>${stat.stream_count || 0}</td>
                    <td>${this.formatPercentage(stat.failure_rate)}</td>
                    <td>
                        <button
                            class="btn btn-small btn-danger statistics-delete-btn"
                            data-account-id="${stat.account_id !== undefined && stat.account_id !== null ? stat.account_id : ''}"
                            data-host="${this.escapeHtml(host)}"
                            data-label="${this.escapeHtml(accountName)}"
                        >
                            Delete history
                        </button>
                    </td>
                </tr>
            `;
        }).join('');

        this.updateStatisticsSortIndicators();
    }

    updateStatisticsSortIndicators() {
        const headers = document.querySelectorAll('#statisticsTable th');
        headers.forEach(header => {
            const indicator = header.querySelector('.sort-indicator');
            if (!indicator) return;

            const column = header.dataset.column;
            if (column === this.statisticsSort.column) {
                indicator.textContent = this.statisticsSort.direction === 'asc' ? '▲' : '▼';
                header.classList.add('active');
            } else {
                indicator.textContent = '';
                header.classList.remove('active');
            }
        });
    }

    compareStatisticsValues(aRow, bRow, column, direction) {
        const dir = direction === 'asc' ? 1 : -1;
        const valueA = this.getStatisticsValue(aRow, column);
        const valueB = this.getStatisticsValue(bRow, column);

        if (valueA === null || valueA === undefined) {
            return 1 * dir;
        }
        if (valueB === null || valueB === undefined) {
            return -1 * dir;
        }

        if (typeof valueA === 'string' || typeof valueB === 'string') {
            return valueA.toString().localeCompare(valueB.toString(), undefined, { sensitivity: 'base' }) * dir;
        }

        const numA = Number(valueA);
        const numB = Number(valueB);

        if (Number.isNaN(numA) || Number.isNaN(numB)) {
            return 0;
        }

        return (numA - numB) * dir;
    }

    getStatisticsValue(row, column) {
        if (column === 'account_name') {
            return row.account_name || row.host || '';
        }
        return row[column];
    }

    formatScore(value) {
        if (value === null || value === undefined) return '--';
        return Number(value).toFixed(1);
    }

    formatBitrate(value) {
        if (value === null || value === undefined) return '--';
        if (value >= 1000) {
            return `${(value / 1000).toFixed(2)} Mbps`;
        }
        return `${Math.round(value)} kbps`;
    }

    formatSpeed(value) {
        if (value === null || value === undefined) return '--';
        return `${Number(value).toFixed(2)}x`;
    }

    formatFramerate(value) {
        if (value === null || value === undefined) return '--';
        const numeric = Number(value);
        if (Number.isNaN(numeric)) {
            return '--';
        }
        return Number.isInteger(numeric) ? `${numeric} fps` : `${numeric.toFixed(2)} fps`;
    }

    formatPercentage(value) {
        if (value === null || value === undefined) return '--';
        return `${Number(value).toFixed(1)}%`;
    }


    async loadSavedMappings() {
        const listEl = document.getElementById('savedMappingsList');
        listEl.innerHTML = '<div class="spinner" style="margin: 20px auto;"></div>';

        try {
            const res = await this.apiFetch('/api/saved-mappings');
            if (!res.ok) {
                const errorText = await res.text();
                console.error('API error:', errorText);
                throw new Error(`Failed to load mappings: ${res.status}`);
            }

            const data = await res.json();
            console.log('Loaded mappings:', data);
            const mappings = data.mappings || [];

            if (mappings.length === 0) {
                listEl.innerHTML = `
                    <div class="no-mappings">
                        <div class="no-mappings-icon">📦</div>
                        <p>No saved mappings found</p>
                    </div>
                `;
                return;
            }

            listEl.innerHTML = mappings.map(mapping => `
                <div class="mapping-item" data-account-id="${mapping.account_id}">
                    <div class="mapping-info">
                        <div class="mapping-name">${this.escapeHtml(mapping.service)}</div>
                        <div class="mapping-meta">
                            Account ID: ${mapping.account_id} •
                            ${mapping.channel_count || 0} channels •
                            ${mapping.stream_count || 0} streams
                        </div>
                    </div>
                    <div class="mapping-actions">
                        <button class="btn-icon danger" onclick="app.deleteSavedMapping(${mapping.account_id})" title="Delete mapping">
                            🗑️ Delete
                        </button>
                    </div>
                </div>
            `).join('');

        } catch (error) {
            console.error('Error loading saved mappings:', error);
            listEl.innerHTML = `
                <div class="no-mappings">
                    <div class="no-mappings-icon">❌</div>
                    <p>Failed to load mappings: ${error.message}</p>
                </div>
            `;
        }
    }

    async deleteSavedMapping(accountId) {
        if (!confirm('Are you sure you want to delete this saved mapping? This cannot be undone.')) {
            return;
        }

        try {
            const res = await this.apiFetch(`/api/saved-mappings/${accountId}`, {
                method: 'DELETE'
            });

            if (!res.ok) throw new Error('Failed to delete mapping');

            this.showOutput(`✅ Deleted saved mapping for account ${accountId}`, 'success');
            await this.loadSavedMappings();
        } catch (error) {
            console.error('Error deleting mapping:', error);
            this.showOutput(`❌ Failed to delete mapping: ${error.message}`, 'error');
        }
    }

    escapeHtml(text) {
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }
}

// Initialize app when DOM is ready
document.addEventListener('DOMContentLoaded', () => {
    window.app = new DispatcharrManager();
});
