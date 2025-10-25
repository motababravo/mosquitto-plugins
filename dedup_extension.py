import logging
import threading
import time

from emqx_extension_sdk.extension import Extension
from emqx_extension_sdk.hook import Hook, HookProvider
from emqx_extension_sdk.model import Message, ClientInfo

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global state to track seen messages in a sliding window
seen_messages = {}
LOCK = threading.Lock()
WINDOW_SECONDS = 60  # Time window for deduplication in seconds

def clean_old_messages():
    """Periodically clean messages older than the window."""
    while True:
        now = time.time()
        with LOCK:
            to_delete = [msg_id for msg_id, timestamp in seen_messages.items() if now - timestamp > WINDOW_SECONDS]
            for msg_id in to_delete:
                del seen_messages[msg_id]
        time.sleep(WINDOW_SECONDS / 2)

def on_message_publish(client_info: ClientInfo, message: Message):
    """Callback function for the 'message.publish' hook."""
    # A simple message ID for deduplication, could be a more complex hash
    dedup_key = f"{client_info.clientid}:{message.topic}:{message.payload}"
    now = time.time()

    with LOCK:
        # Check if message is a duplicate within the window
        if dedup_key in seen_messages and (now - seen_messages[dedup_key]) < WINDOW_SECONDS:
            logger.info(f"Duplicate message detected from {client_info.clientid} on topic {message.topic}")
            return False  # Return False to drop the message
        
        # New message, add it to the tracking set
        seen_messages[dedup_key] = now
        logger.info(f"New message from {client_info.clientid} on topic {message.topic}")
        return True  # Return True to allow the message to be published

class DedupExtension(Extension):
    """EMQX Extension for message deduplication."""

    def __init__(self):
        super().__init__()
        # Start a background thread for cleanup
        self.cleanup_thread = threading.Thread(target=clean_old_messages)
        self.cleanup_thread.daemon = True
        self.cleanup_thread.start()

    def hooks(self) -> HookProvider:
        """Register the custom hooks."""
        provider = HookProvider()
        provider.register_message_publish_hook(on_message_publish)
        return provider

# Entry point for the extension
if __name__ == '__main__':
    extension = DedupExtension()
    extension.run()
