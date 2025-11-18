"""
Dispatcharr API Client
Professional wrapper for Dispatcharr API operations
"""
import requests
from typing import Optional, List, Dict, Any
from dataclasses import dataclass
import logging

logger = logging.getLogger(__name__)


@dataclass
class DispatcharrConfig:
    """Configuration for Dispatcharr connection"""
    uri: str = ''
    username: str = ''
    password: str = ''
    refresh_token: str = ''


class DispatcharrError(Exception):
    """Base exception for Dispatcharr operations"""
    pass


class AuthenticationError(DispatcharrError):
    """Raised when authentication fails"""
    pass


class DispatcharrClient:
    def __init__(self, uri: str = None, access_token: str = None):
        self.config = DispatcharrConfig(uri or '')
        self.session = requests.Session()
        self._authenticated = False

        # Initialize using access token
        if uri:
            self.config.uri = uri

        if access_token:
            self.update_access_token(access_token)

        # Cache for API data
        self._cache = {
            'channels': None,
            'streams': None,
            'logos': None,
            'groups': None,
            'accounts': None,
            'epgs': None,
            'epgdata': None
        }

    @property
    def is_authenticated(self) -> bool:
        return self._authenticated

    def update_access_token(self, new_token: str):
        """Update client with new access token after refresh."""
        if not new_token:
            raise AuthenticationError("Empty access token")

        self.session.headers.update({"Authorization": f"Bearer {new_token}"})
        self._authenticated = True
        logger.info("Client access token updated.")
    # ------------------------------------------------------------------

    def authenticate(self, username: str, password: str) -> Dict[str, str]:
        try:
            payload = {'username': username, 'password': password}
            response = self.session.post(
                f'{self.config.uri}/api/accounts/token/',
                json=payload,
                timeout=10
            )
            response.raise_for_status()

            token_data = response.json()
            access_token = token_data.get('access')
            refresh_token = token_data.get('refresh')
            self.config.refresh_token = refresh_token

            if not access_token or not refresh_token:
                raise AuthenticationError("Invalid token response")

            self.update_access_token(access_token)
            return {'access': access_token, 'refresh': refresh_token}

        except requests.exceptions.RequestException as e:
            raise AuthenticationError(f"Authentication failed: {e}")

    def refresh_token(self, refresh_token: str) -> str:
        try:
            response = self.session.post(
                f'{self.config.uri}/api/accounts/token/refresh/',
                json={'refresh': refresh_token},
                timeout=10
            )
            response.raise_for_status()

            new_access = response.json().get('access')
            if not new_access:
                raise AuthenticationError("No access token returned")

            self.update_access_token(new_access)
            return new_access

        except requests.exceptions.RequestException as e:
            raise AuthenticationError(f"Token refresh failed: {e}")

    def _make_request(self, method: str, endpoint: str, **kwargs):
        if not self._authenticated:
            raise DispatcharrError("Client not authenticated")

        url = f"{self.config.uri}{endpoint}"

        try:
            response = self.session.request(method, url, timeout=30, **kwargs)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            raise DispatcharrError(f"API request failed: {e}")

    def get_channels(self, include_streams: bool = True) -> List[Dict[str, Any]]:
        params = {'include_streams': 'true'} if include_streams else {}
        channels = self._make_request('GET', '/api/channels/channels/', params=params)
        if isinstance(channels, list):
            channels.reverse()
        self._cache['channels'] = channels
        return channels

    def get_streams(self):
        streams = []
        url = '/api/channels/streams/'

        while url:
            data = self._make_request('GET', url)
            streams.extend(data.get('results', []))
            url = data.get('next')
            if url and url.startswith('/'):
                pass
            elif url and not url.startswith('http'):
                url = f"/api/channels/streams/?{url.split('?')[1]}"
            elif url:
                url = url.replace(self.config.uri, '')

        self._cache['streams'] = streams
        return streams

    def get_logos(self) -> List[Dict[str, Any]]:
        """Fetch all logos"""
        logos = self._make_request('GET', '/api/channels/logos/', params={'no_pagination': 'true'})
        self._cache['logos'] = logos
        return logos

    def get_groups(self) -> List[Dict[str, Any]]:
        """Fetch all channel groups"""
        groups = self._make_request('GET', '/api/channels/groups/')
        self._cache['groups'] = groups
        return groups

    def get_accounts(self) -> List[Dict[str, Any]]:
        """Fetch all M3U accounts"""
        accounts = self._make_request('GET', '/api/m3u/accounts/')
        self._cache['accounts'] = accounts
        return accounts

    def get_epgs(self) -> List[Dict[str, Any]]:
        """Fetch all EPG sources"""
        epgs = self._make_request('GET', '/api/epg/sources/')
        self._cache['epgs'] = epgs
        return epgs

    def get_epgdata(self) -> List[Dict[str, Any]]:
        """Fetch all EPG data"""
        epgdata = self._make_request('GET', '/api/epg/epgdata/')
        self._cache['epgdata'] = epgdata
        return epgdata

    def update_channel(self, channel_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update channel configuration

        Args:
            channel_id: ID of channel to update
            payload: Update payload

        Returns:
            Updated channel data
        """
        endpoint = f'/api/channels/channels/{channel_id}/'
        response = self._make_request('PATCH', endpoint, json=payload)

        # Refresh channels cache
        self.get_channels()
        return response

    def create_channel(self, name: str, channel_number: int,
                      tvg_id: Optional[str] = None,
                      epg_data_id: Optional[int] = None,
                      logo_id: Optional[int] = None,
                      streams: Optional[List[int]] = None) -> Dict[str, Any]:
        """
        Create new channel

        Args:
            name: Channel name
            channel_number: Channel number
            tvg_id: TVG ID
            epg_data_id: EPG data ID
            logo_id: Logo ID
            streams: List of stream IDs

        Returns:
            Created channel data
        """
        payload = {
            "name": name,
            "channel_number": channel_number,
            "channel_group_id": "1",
            "stream_profile_id": None,
            "tvg_id": tvg_id,
            "tvc_guide_stationid": None,
            "epg_data_id": epg_data_id,
            "logo_id": logo_id,
            "user_level": "0",
            "streams": streams or []
        }

        response = self._make_request('POST', '/api/channels/channels/', json=payload)
        self.get_channels()
        return response

    def create_logo(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create new logo

        Args:
            payload: Logo creation payload

        Returns:
            Created logo data
        """
        response = self._make_request('POST', '/api/channels/logos/', json=payload)
        self.get_logos()
        return response

    def find_channel(self, channel_id: Optional[int] = None,
                    channel_name: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """
        Find channel by ID or name

        Args:
            channel_id: Channel ID to search for
            channel_name: Channel name to search for (case-insensitive)

        Returns:
            Channel dictionary if found, None otherwise
        """
        channels = self._cache.get('channels') or self.get_channels()

        if channel_id:
            return next((ch for ch in channels if ch.get('id') == channel_id), None)
        elif channel_name:
            return next(
                (ch for ch in channels if ch.get('name', '').lower() == channel_name.lower()),
                None
            )
        return None

    def remove_streams(self, stream_ids: List[int]) -> Dict[str, Any]:
        """
        Bulk delete streams by IDs

        Args:
            stream_ids: List of stream IDs to delete

        Returns:
            Response from API
        """
        if not stream_ids:
            logger.warning("No stream IDs provided for deletion")
            return {'deleted': 0}

        payload = {"stream_ids": stream_ids}

        try:
            # Note: Using session.request directly to handle DELETE with JSON body
            url = f"{self.config.uri}/api/channels/streams/bulk-delete/"
            response = self.session.delete(url, json=payload, timeout=30)
            response.raise_for_status()

            logger.info(f"Successfully deleted {len(stream_ids)} streams")

            # Refresh streams cache
            self.get_streams()

            return response.json() if response.text else {'deleted': len(stream_ids)}
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to delete streams: {e}")
            raise DispatcharrError(f"Failed to delete streams: {e}")

    def get_unused_streams_info(self) -> Dict[str, Any]:
        """
        Get information about unused streams without deleting them

        Returns:
            Dictionary with statistics about unused streams
        """
        logger.info("Finding unused streams...")

        # Get all channels with their streams
        channels = self._cache.get('channels') or self.get_channels()

        # Get all streams
        all_streams = self._cache.get('streams') or self.get_streams()

        # Collect all assigned stream IDs
        assigned_stream_ids = set()
        for channel in channels:
            channel_streams = channel.get('streams', [])
            for stream in channel_streams:
                if isinstance(stream, dict):
                    assigned_stream_ids.add(stream.get('id'))
                elif isinstance(stream, int):
                    assigned_stream_ids.add(stream)

        # Find unassigned streams
        unassigned_stream_ids = [
            stream.get('id')
            for stream in all_streams
            if stream.get('id') not in assigned_stream_ids
        ]

        logger.info(f"Found {len(unassigned_stream_ids)} unused streams out of {len(all_streams)} total")

        return {
            'unused_count': len(unassigned_stream_ids),
            'unused_ids': unassigned_stream_ids,
            'total_streams': len(all_streams),
            'assigned_streams': len(assigned_stream_ids)
        }

    def remove_unused_streams(self, unused_stream_ids: List[int] = None) -> Dict[str, Any]:
        """
        Remove all streams that are not assigned to any channel

        Args:
            unused_stream_ids: Optional list of stream IDs to remove. If not provided, will calculate them.

        Returns:
            Dictionary with count of removed streams and list of IDs
        """
        if unused_stream_ids is None:
            # Calculate unused streams if not provided
            info = self.get_unused_streams_info()
            unused_stream_ids = info['unused_ids']
            total_streams = info['total_streams']
            assigned_streams = info['assigned_streams']
        else:
            # Use provided IDs
            all_streams = self._cache.get('streams') or self.get_streams()
            total_streams = len(all_streams)
            assigned_streams = total_streams - len(unused_stream_ids)

        if not unused_stream_ids:
            logger.info("No unused streams to remove")
            return {
                'removed_count': 0,
                'removed_ids': [],
                'total_streams': total_streams,
                'assigned_streams': assigned_streams
            }

        # Remove unused streams
        self.remove_streams(unused_stream_ids)

        return {
            'removed_count': len(unused_stream_ids),
            'removed_ids': unused_stream_ids,
            'total_streams': total_streams,
            'assigned_streams': assigned_streams
        }

    def refresh_all_data(self):
        """Refresh all cached data from API"""
        logger.info("Refreshing all data from Dispatcharr API")
        self.get_accounts()
        self.get_groups()
        self.get_streams()
        self.get_logos()
        self.get_channels()
        self.get_epgs()
        self.get_epgdata()
        logger.info("Data refresh complete")
