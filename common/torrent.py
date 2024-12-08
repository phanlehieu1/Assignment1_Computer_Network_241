import hashlib
import os
import time
from common.utils import bencode  # Sử dụng hàm bencode từ hash_dong.py


class TorrentMetaInfo:
    PIECE_LENGTH = 512 * 1024  # 512KB

    def __init__(self):
        self.announce = ""      # URL của tracker
        self.creation_date = int(time.time())
        self.info = {
            "piece length": self.PIECE_LENGTH,
            "pieces": [],       # Danh sách SHA1 hash của từng piece
            "name": "",        # Tên của torrent
            "files": [],        # Thông tin về các file trong torrent
            "is_folder": False,  # Thêm trường đánh dấu folder
            "total_size": 0    # Thêm trường kích thước tổng
        }

    def create_torrent(self, file_path, tracker_url):
        """Tạo torrent từ file."""
        self.announce = tracker_url

        if os.path.isfile(file_path):
            return self._create_single_file_torrent(file_path)
        return self._create_multi_file_torrent(file_path)

    def _create_single_file_torrent(self, file_path):
        """Tạo torrent cho một file đơn."""
        self.info["name"] = os.path.basename(file_path)
        self.info["length"] = os.path.getsize(file_path)

        with open(file_path, "rb") as f:
            while True:
                piece = f.read(self.PIECE_LENGTH)
                if not piece:
                    break
                piece_hash = hashlib.sha1(piece).digest()
                self.info["pieces"].append(piece_hash)

        return self.get_info_hash()

    def _create_multi_file_torrent(self, folder_path):
        """Create torrent for a folder."""
        self.info["name"] = os.path.basename(folder_path)
        self.info["is_folder"] = True  # Đánh dấu là folder
        total_size = 0

        # Walk through the directory
        all_files_data = b""
        for root, _, files in os.walk(folder_path):
            for file_name in files:
                file_path = os.path.join(root, file_name)
                relative_path = os.path.relpath(file_path, folder_path)
                file_size = os.path.getsize(file_path)
                total_size += file_size

                # Add file info
                self.info["files"].append({
                    "path": relative_path.split(os.sep),
                    "length": file_size
                })

                # Read file data
                with open(file_path, "rb") as f:
                    file_data = f.read()
                    all_files_data += file_data

        self.info["total_size"] = total_size  # Lưu kích thước tổng

        # Calculate pieces
        for i in range(0, len(all_files_data), self.PIECE_LENGTH):
            piece = all_files_data[i:i + self.PIECE_LENGTH]
            piece_hash = hashlib.sha1(piece).digest()
            self.info["pieces"].append(piece_hash)

        return self.get_info_hash()

    def get_info_hash(self):
        """Tính toán info_hash của torrent."""
        info_encoded = bencode(self.info)
        return hashlib.sha1(info_encoded).hexdigest()

    def get_magnet_link(self, tracker_url):
        """Tạo magnet link."""
        info_hash = self.get_info_hash()
        magnet = f"magnet:?xt=urn:btih:{info_hash}&tr={tracker_url}&dn={self.info['name']}"
        if self.info["is_folder"]:
            magnet += "&is_folder=1"  # Thêm thông tin folder vào magnet link
        return magnet

    @staticmethod
    def parse_magnet_link(magnet_link: str) -> dict:
        """Parse magnet link để lấy info_hash và tracker_url."""
        if not magnet_link.startswith("magnet:?"):
            raise ValueError("Invalid magnet link format")

        params = {}
        parts = magnet_link[8:].split("&")
        for part in parts:
            if "=" in part:
                key, value = part.split("=", 1)
                if key == "xt" and value.startswith("urn:btih:"):
                    params["info_hash"] = value[9:]
                elif key == "tr":
                    params["tracker_url"] = value
                elif key == "dn":
                    params["name"] = value
                elif key == "is_folder":  # Parse thông tin folder
                    params["is_folder"] = True

        if "info_hash" not in params:
            raise ValueError("Missing info_hash in magnet link")

        return params
