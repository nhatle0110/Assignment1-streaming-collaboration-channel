"""
apps.filetransfer
~~~~~~~~~~~~~~~~~

Files on a CCP stream: the sender reads a file as 1000-byte segments, the
receiver writes each segment at its offset into downloads/.parts/<file_id>.part
and, once the FIN segment and every byte have arrived, checks the SHA-256 before
moving it to downloads/<filename>.
"""
import hashlib
import os

from streaprous_socket.wire import SEGMENT_SIZE


def file_info(path):
    """(size in bytes, SHA-256 hex) of a file."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(1 << 16):
            digest.update(block)
    return os.path.getsize(path), digest.hexdigest()


def iter_segments(path, size):
    """Yield (offset, data, fin), reading the file only as the sender's window opens."""
    if size == 0:
        yield 0, b"", True                 # an empty file is one empty FIN segment
        return
    with open(path, "rb") as f:
        for offset in range(0, size, SEGMENT_SIZE):
            data = f.read(SEGMENT_SIZE)
            yield offset, data, offset + len(data) == size


class FileReceiver:
    def __init__(self, file_id, filename, size, sha256, download_dir):
        self.file_id, self.size, self.sha256 = file_id, size, sha256
        # The name comes from another user: keep only its last part, so that
        # "../../x" cannot write outside download_dir.
        name = os.path.basename(filename)
        self.final_path = os.path.join(download_dir, file_id if name in ("", ".", "..") else name)
        self.temp_path = os.path.join(download_dir, ".parts", f"{file_id}.part")
        os.makedirs(os.path.dirname(self.temp_path), exist_ok=True)
        self._file = open(self.temp_path, "w+b")
        self._offsets = set()
        self._fin = False
        self.received = 0

    def on_data(self, offset, data, fin):
        """Write one segment. True once the file is complete."""
        self._fin = self._fin or fin
        if offset not in self._offsets:
            self._offsets.add(offset)
            self._file.seek(offset)
            self._file.write(data)
            self.received += len(data)
        return self._fin and self.received == self.size

    def finish(self):
        """Check the SHA-256 and move the file into place. Returns the error, or None."""
        self._file.close()
        if file_info(self.temp_path)[1] != self.sha256:
            os.remove(self.temp_path)
            return "SHA-256 mismatch"
        os.replace(self.temp_path, self.final_path)
        return None

    def abort(self):
        self._file.close()
        os.remove(self.temp_path)
