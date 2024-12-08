import hashlib  # Thư viện để tạo hash
import json
import os
import socket
import threading
from threading import Thread, Timer
import time
from operator import itemgetter
from itertools import groupby

from common.utils import generate_random_port
from common.utils import set_socket
from common.utils import free_socket
from common.torrent import TorrentMetaInfo


class Client:
    def __init__(self, tracker_host='localhost', tracker_port=5000, peer_id="peer0", port=6000, client_folder="client1"):
        self.tracker_host = tracker_host
        self.tracker_port = tracker_port
        self.peer_id = peer_id
        self.port = port
        self.downloaded = 0
        self.downloaded_files = {}  # new
        self.peers = []
        self.keepalive_interval = 60  # Khoảng thời gian giữa các tín hiệu keepalive
        self.is_running = True
        self.client_folder = client_folder  # Thư mục dành riêng cho client

        # Khởi tạo thư mục nếu chưa tồn tại
        self.local_folder = os.path.join(self.client_folder, "local")
        self.repo_folder = os.path.join(self.client_folder, "repo")

        if not os.path.exists(self.local_folder):
            os.makedirs(self.local_folder)
        if not os.path.exists(self.repo_folder):
            os.makedirs(self.repo_folder)

        # Tạo socket để lắng nghe yêu cầu từ các peer khác
        self.upload_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.upload_socket.bind(('localhost', self.port))
        self.upload_socket.listen(5)
        print(
            f"{self.peer_id} đang lắng nghe các yêu cầu tải xuống tại cổng {self.port}.")

        # Tạo socket lâu dài cho kết nối keepalive
        self.keepalive_socket = socket.socket(
            socket.AF_INET, socket.SOCK_STREAM)
        self.keepalive_socket.connect((self.tracker_host, self.tracker_port))
        print(
            f"{self.peer_id} đã kết nối keepalive với Tracker tại cổng {self.tracker_port}.")

    def calculate_info_hash(self, file_name):
        """Tính mã hash cho tên file dùng hàm SHA-1."""
        return hashlib.sha1(file_name.encode()).hexdigest()

    def send_request(self, event, info_hash):
        """Gửi yêu cầu đến Tracker với sự kiện cụ thể."""
        request = {
            "info_hash": info_hash,
            "peer_id": self.peer_id,
            "port": self.port,
            "downloaded": self.downloaded,
            "event": event
        }

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.connect((self.tracker_host, self.tracker_port))
            sock.sendall(json.dumps(request).encode())

            # Nhận phản hồi từ Tracker
            response = sock.recv(1024).decode()

            # Kiểm tra xem response có dữ liệu hay không
            if not response:
                print("Không nhận được phản hồi từ Tracker hoặc nhận phản hồi rỗng.")
                return {}  # Trả về một dictionary trống để tránh lỗi

            try:
                return json.loads(response)
            except json.JSONDecodeError:
                print(f"Lỗi khi giải mã JSON: {response}")
                return {}  # Trả về dictionary trống nếu JSON không hợp lệ

    def upload(self, path, is_folder=False):
        """Đăng ký file hoặc folder với Tracker để chia sẻ."""
        full_path = os.path.join(self.local_folder, path)

        if not os.path.exists(full_path):
            print(f"'{path}' không tồn tại trong thư mục local.")
            return

        # Tạo torrent metadata
        torrent = TorrentMetaInfo()
        tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
        info_hash = torrent.create_torrent(full_path, tracker_url)

        # Copy files to repo
        dest_path = os.path.join(self.repo_folder, os.path.basename(path))
        if is_folder:
            self._copy_directory(full_path, dest_path)
        else:
            with open(full_path, "rb") as src, open(dest_path, "wb") as dst:
                dst.write(src.read())

        print("Hash của torrent:", info_hash)
        response = self.send_request("started", info_hash)
        self.peers = response.get("peers", [])
        print(f"'{path}' đã được đăng ký để chia sẻ với các peer.")

        magnet_link = torrent.get_magnet_link(tracker_url)
        print(f"Magnet link: {magnet_link}")

    def _copy_directory(self, src, dst):
        """Copy entire directory structure."""
        if not os.path.exists(dst):
            os.makedirs(dst)
        for item in os.listdir(src):
            s = os.path.join(src, item)
            d = os.path.join(dst, item)
            if os.path.isdir(s):
                self._copy_directory(s, d)
            else:
                with open(s, "rb") as src_file, open(d, "wb") as dst_file:
                    dst_file.write(src_file.read())

    def ask_file_size(self, filename: str, file_owner: dict) -> int:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((file_owner['ip'], file_owner['port']))
                # Gửi request dạng JSON
                request = {
                    "type": "get_size",
                    "filename": filename
                }
                sock.sendall(json.dumps(request).encode())

                data = sock.recv(1024)
                response = json.loads(data.decode())

                if response.get("status") == "ok":
                    return response.get("size", -1)
                else:
                    print(f"Lỗi: {response.get('message', 'Unknown error')}")
                    return -1
        except Exception as e:
            print(
                f"Lỗi khi hỏi kích thước tệp từ {file_owner['peer_id']}: {e}")
            return -1

    def receive_chunk(self, filename: str, range: tuple, file_owner: dict):
        """Nhận một phần của file từ peer."""
        try:
            print(
                f"\nĐang tải chunk từ {file_owner['peer_id']} (range: {range[0]}-{range[1]})")
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((file_owner['ip'], file_owner['port']))
                request = {
                    "filename": filename,
                    "range": range
                }
                sock.sendall(json.dumps(request).encode())

                data = sock.recv(1024 * 1024)  # Tăng buffer size
                response = json.loads(data.decode())

                if response.get("status") == "ok":
                    # Kiểm tra kiểu encoding và decode dữ liệu tương ứng
                    if response.get("encoding") == "base64":
                        import base64
                        binary_data = base64.b64decode(response["data"])
                    else:
                        binary_data = bytes.fromhex(response["data"])

                    chunk_info = {
                        "idx": response["idx"],
                        "data": binary_data,
                        "range": range,
                        "from_peer": file_owner['peer_id']
                    }
                    self.downloaded_files[filename].append(chunk_info)
                    print(
                        f"Đã nhận chunk từ {file_owner['peer_id']} thành công")
                else:
                    print(
                        f"Lỗi khi tải từ {file_owner['peer_id']}: {response.get('message', 'Unknown error')}")
        except Exception as e:
            print(
                f"Lỗi khi nhận phần của file từ peer {file_owner['peer_id']}: {e}")

    def sort_downloaded_chunks(self, filename: str) -> list:
        sort_result_by_range = sorted(self.downloaded_files[filename],
                                      key=itemgetter("range"))
        group_by_range = groupby(sort_result_by_range,
                                 key=lambda i: i["range"])
        sorted_downloaded_chunks = []
        for key, value in group_by_range:
            value_sorted_by_idx = sorted(value, key=itemgetter("idx"))
            sorted_downloaded_chunks.append(value_sorted_by_idx)

        return sorted_downloaded_chunks

    def split_file_owners(self, file_owners: list, filename: str):
        """Chia danh sách peers để tải file."""
        # Lọc ra các peer khác, không bao gồm chính mình
        owners = [owner for owner in file_owners if owner['peer_id']
                  != self.peer_id]

        if len(owners) == 0:
            print(f"Không ai có {filename}")
            return

        # Chỉ sử dụng tối đa 5 peers
        to_be_used_owners = owners[:5]
        print(
            f"Sẽ tải từ {len(to_be_used_owners)} peers: {[owner['peer_id'] for owner in to_be_used_owners]}")

        # Lấy kích thước file từ peer đầu tiên
        file_size = self.ask_file_size(
            filename=filename, file_owner=to_be_used_owners[0])

        if file_size == -1:
            print("Không thể lấy kích thước file")
            return

        step = file_size / len(to_be_used_owners)
        chunks_ranges = [(round(step*i), round(step*(i+1)))
                         for i in range(len(to_be_used_owners))]

        self.downloaded_files[filename] = []
        neighboring_peers_threads = []

        for idx, owner in enumerate(to_be_used_owners):
            t = threading.Thread(target=self.receive_chunk,
                                 args=(filename, chunks_ranges[idx], owner))
            t.daemon = True
            t.start()
            neighboring_peers_threads.append(t)

        for t in neighboring_peers_threads:
            t.join()

    def download(self, magnet_link=None, file_name=None):
        """Tải file từ magnet link hoặc tên file."""
        if not magnet_link and not file_name:
            raise ValueError("Phải cung cấp magnet link hoặc tên file")

        info_hash = None
        if magnet_link:
            try:
                # Parse magnet link để lấy info_hash và tên file
                magnet_info = TorrentMetaInfo.parse_magnet_link(magnet_link)
                info_hash = magnet_info["info_hash"]
                file_name = magnet_info["name"]  # Lấy tên file từ magnet link
            except ValueError as e:
                print(f"Lỗi magnet link: {e}")
                return
        else:
            # Tính info_hash từ tên file (cách cũ)
            info_hash = self.calculate_info_hash(file_name)

        # Kiểm tra file đã tồn tại
        if file_name:
            file_path = os.path.join(self.repo_folder, file_name)
            if os.path.exists(file_path):
                print(f"File '{file_name}' đã có sẵn trong thư mục của bạn.")
                return

        # Gửi yêu cầu tới Tracker để lấy danh sách peer có file
        response = self.send_request("get_peers", info_hash)
        self.peers = response.get("peers", [])

        if not self.peers:
            print("Không có peer nào có file này.")
            return

        # Nếu có peer, tiến hành tải file
        self.split_file_owners(file_owners=self.peers, filename=file_name)

        # Ghép file từ các chunks đã tải
        if self.downloaded_files.get(file_name):
            # Sắp xếp các chunk theo range để ghép đúng thứ tự
            sorted_chunks = sorted(self.downloaded_files[file_name],
                                   key=lambda x: x['range'][0])

            # Tạo file đích trong thư mục repo
            output_path = os.path.join(self.repo_folder, file_name)
            with open(output_path, 'wb') as f:
                for chunk in sorted_chunks:
                    f.write(chunk['data'])

            # Đăng ký trạng thái hoàn tất tải với Tracker
            self.send_request("completed", info_hash)
            print(
                f"Tải thành công file '{file_name}' và lưu vào thư mục của bạn.")
        else:
            print(f"Không thể tải file '{file_name}'")

    def _get_torrent_info(self, peer, info_hash):
        """Get torrent metadata from peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                request = {
                    "type": "get_torrent_info",
                    "info_hash": info_hash,
                    "filename": peer.get('filename')
                }
                sock.sendall(json.dumps(request).encode())
                response = json.loads(sock.recv(4096).decode())
                print("Response:", response)
                return response.get("info")
        except Exception as e:
            print(f"Lỗi khi lấy thông tin torrent: {e}")
            return None

    def _download_file(self, file_path, file_size, peers):
        """Download single file from peers."""
        # Chia file thành các chunks và tải về
        self.split_file_owners(peers, file_path)

        # Ghép file từ các chunks đã tải
        if self.downloaded_files.get(file_path):
            # Sắp xếp các chunk theo range để ghép đúng thứ tự
            sorted_chunks = sorted(self.downloaded_files[file_path],
                                   key=lambda x: x['range'][0])

            # Tạo file đích trong thư mục repo
            output_path = os.path.join(
                self.repo_folder, os.path.basename(file_path))

            # Đảm bảo thư mục cha tồn tại
            os.makedirs(os.path.dirname(output_path), exist_ok=True)

            # Ghi file
            with open(output_path, 'wb') as f:
                for chunk in sorted_chunks:
                    # Dữ liệu đã là bytes, không cần chuyển đổi nữa
                    f.write(chunk['data'])

            print(f"Đã lưu file '{file_path}' vào {output_path}")
        else:
            print(f"Không thể tải file '{file_path}'")

    def download_from_peer(self, peer, file_name):
        """Kết nối và tải file từ một peer cụ thể."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                sock.sendall(file_name.encode())  # Yêu cầu file từ peer

                # Nhận phần dữ liệu đầu tiên và kiểm tra nếu là lỗi
                first_chunk = sock.recv(1024)
                if first_chunk == b"ERROR: File not found":
                    print(
                        f"Peer {peer['peer_id']} không có file '{file_name}'.")
                    return False

                # Mở file và bắt đầu ghi khi không có lỗi
                with open(os.path.join(self.local_folder, file_name), "wb") as f:
                    f.write(first_chunk)

                    # Tiếp tục nhận dữ liệu và ghi vào file
                    while True:
                        data = sock.recv(1024)
                        if not data:
                            break
                        f.write(data)

            return True
        except Exception as e:
            print(f"Lỗi khi tải từ peer {peer['peer_id']}: {e}")
            return False

    def handle_peer_requests(self):
        """Lắng nghe các yêu cầu tải file từ các peer khác."""
        while self.is_running:
            try:
                peer_socket, peer_address = self.upload_socket.accept()
                print(f"Đang xử lý yêu cầu tải từ {peer_address}")
                threading.Thread(target=self.send_file_to_peer,
                                 args=(peer_socket,)).start()
            except Exception as e:
                print(f"Lỗi trong quá trình xử lý yêu cầu từ peer: {e}")

    def send_file_to_peer(self, peer_socket):
        """Gửi file cho một peer yêu cầu."""
        try:
            # Nhận request từ peer
            request_data = peer_socket.recv(1024).decode()
            request = json.loads(request_data)

            if isinstance(request, dict):
                file_name = request.get("filename")
                if not file_name:  # Kiểm tra tên file
                    raise ValueError("Invalid filename")

                file_path = os.path.join(self.repo_folder, file_name)
                request_type = request.get("type")

                if request_type == "get_size":
                    # Xử lý yêu cầu lấy kích thước file
                    if os.path.exists(file_path):
                        file_size = os.path.getsize(file_path)
                        response = {
                            "status": "ok",
                            "size": file_size
                        }
                    else:
                        response = {
                            "status": "error",
                            "message": "File not found"
                        }
                    peer_socket.sendall(json.dumps(response).encode())
                    return

                # Xử lý yêu cầu lấy chunk
                chunk_range = request.get("range")
                if chunk_range:
                    if os.path.exists(file_path):
                        try:
                            with open(file_path, "rb") as f:
                                f.seek(chunk_range[0])
                                chunk_size = chunk_range[1] - chunk_range[0]
                                data = f.read(chunk_size)
                                # Chuyển bytes thành base64 string để truyền qua JSON
                                import base64
                                encoded_data = base64.b64encode(
                                    data).decode('utf-8')
                                chunk_data = {
                                    "status": "ok",
                                    "idx": -1,
                                    "data": encoded_data,
                                    "encoding": "base64"  # Đánh dấu kiểu encoding
                                }
                                peer_socket.sendall(
                                    json.dumps(chunk_data).encode())
                        except Exception as e:
                            print(f"Lỗi khi đọc file: {e}")
                            response = {
                                "status": "error",
                                "message": str(e)
                            }
                            peer_socket.sendall(json.dumps(response).encode())
                    else:
                        response = {
                            "status": "error",
                            "message": "File not found"
                        }
                        peer_socket.sendall(json.dumps(response).encode())

        except Exception as e:
            print(f"Lỗi khi gửi file cho peer: {e}")
            response = {
                "status": "error",
                "message": str(e)
            }
            try:
                peer_socket.sendall(json.dumps(response).encode())
            except:
                pass
        finally:
            peer_socket.close()

    def stop(self, file_name):
        """Ngừng chia sẻ file với Tracker."""
        info_hash = self.calculate_info_hash(file_name)
        response = self.send_request("stopped", info_hash)
        print("Đã ngừng chia sẻ file.")

    def send_keepalive(self):
        """Gửi tín hiệu keepalive định kỳ đến Tracker qua kết nối lâu dài."""
        while self.is_running:
            time.sleep(self.keepalive_interval)
            keepalive_request = {
                "peer_id": self.peer_id,
                "port": self.port,
                "event": "keepalive"
            }
            self.keepalive_socket.sendall(
                json.dumps(keepalive_request).encode())
            print("Gửi tín hiệu keepalive đến Tracker.")

    def cmd_interface(self):
        """Giao diện dòng lệnh cho client."""
        keepalive_thread = threading.Thread(
            target=self.send_keepalive, daemon=True)
        keepalive_thread.start()

        listen_thread = threading.Thread(
            target=self.handle_peer_requests, daemon=True)
        listen_thread.start()

        while True:
            print("\nChọn hành động:")
            print("1. Upload file")
            print("2. Upload folder")
            print("3. Download file/folder")
            print("4. Stop sharing")
            print("5. Thoát")
            choice = input("Nhập lựa chọn của bạn (1-5): ")

            if choice == "1":
                file_name = input("Nhập tên file cần upload: ")
                self.upload(file_name, is_folder=False)
            elif choice == "2":
                folder_name = input("Nhập tên folder cần upload: ")
                self.upload_folder(folder_name)
            elif choice == "3":
                magnet = input("Nhập magnet link cần download: ")
                if "is_folder=1" in magnet:
                    self.download_folder(magnet)
                else:
                    self.download(magnet)
            elif choice == "4":
                name = input("Nhập tên file/folder cần dừng chia sẻ: ")
                self.stop(name)
            elif choice == "5":
                print("Đang thoát...")
                self.is_running = False
                break
            else:
                print("Lựa chọn không hợp lệ. Vui lòng chọn lại.")

    def _get_filename_from_hash(self, info_hash):
        """Get filename from info_hash by checking repo directory."""
        for filename in os.listdir(self.repo_folder):
            file_path = os.path.join(self.repo_folder, filename)
            if os.path.isfile(file_path):
                torrent = TorrentMetaInfo()
                tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
                test_hash = torrent.create_torrent(file_path, tracker_url)
                if test_hash == info_hash:
                    return filename
        return None

    def upload_folder(self, folder_name):
        """Upload một folder để chia sẻ."""
        try:
            full_path = os.path.join(self.local_folder, folder_name)
            if not os.path.exists(full_path) or not os.path.isdir(full_path):
                print(f"'{folder_name}' không tồn tại hoặc không phải là folder.")
                return

            # Tạo torrent metadata cho folder
            torrent = TorrentMetaInfo()
            tracker_url = f"http://{self.tracker_host}:{self.tracker_port}"
            info_hash = torrent.create_torrent(full_path, tracker_url)

            # Copy folder vào repo
            dest_path = os.path.join(self.repo_folder, folder_name)
            self._copy_directory(full_path, dest_path)

            print("Hash của torrent:", info_hash)
            response = self.send_request("started", info_hash)
            self.peers = response.get("peers", [])
            print(f"'{folder_name}' đã được đăng ký để chia sẻ.")

            magnet_link = torrent.get_magnet_link(tracker_url)
            print(f"Magnet link: {magnet_link}")
            return magnet_link

        except Exception as e:
            print(f"Lỗi khi upload folder: {e}")
            return None

    def download_folder(self, magnet_link):
        """Download một folder từ magnet link."""
        try:
            # Parse magnet link
            magnet_info = TorrentMetaInfo.parse_magnet_link(magnet_link)
            info_hash = magnet_info["info_hash"]
            folder_name = magnet_info["name"]

            # Kiểm tra folder đã tồn tại
            dest_path = os.path.join(self.repo_folder, folder_name)
            if os.path.exists(dest_path):
                print(f"Folder '{folder_name}' đã tồn tại.")
                return False

            # Lấy danh sách peer từ tracker
            response = self.send_request("get_peers", info_hash)
            peers = response.get("peers", [])
            if not peers:
                print("Không có peer nào có folder này.")
                return False

            # Lấy cấu trúc folder từ peer đầu tiên
            folder_structure = self._get_folder_structure(
                peers[0], folder_name)
            if not folder_structure:
                print("Không thể lấy cấu trúc folder.")
                return False

            # Tạo folder đích
            os.makedirs(dest_path, exist_ok=True)

            # Tải từng file trong folder
            success = True
            for file_info in folder_structure:
                relative_path = file_info["path"]
                file_size = file_info["size"]

                # Tạo thư mục con nếu cần
                full_path = os.path.join(dest_path, relative_path)
                os.makedirs(os.path.dirname(full_path), exist_ok=True)

                print(f"\nĐang tải {relative_path}...")
                if not self._download_file(relative_path, file_size, peers):
                    print(f"Lỗi khi tải {relative_path}")
                    success = False
                    break

            if success:
                print(f"\nĐã tải xong folder '{folder_name}'")
                self.send_request("completed", info_hash)
                return True
            return False

        except Exception as e:
            print(f"Lỗi khi download folder: {e}")
            return False

    def _get_folder_structure(self, peer, folder_name):
        """Lấy cấu trúc folder từ peer."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.connect((peer['ip'], peer['port']))
                request = {
                    "type": "get_folder_structure",
                    "folder_name": folder_name
                }
                sock.sendall(json.dumps(request).encode())

                response = json.loads(sock.recv(4096).decode())
                if response.get("status") == "ok":
                    return response.get("structure")
                print(f"Lỗi: {response.get('message')}")
                return None
        except Exception as e:
            print(f"Lỗi khi lấy cấu trúc folder: {e}")
            return None

    def _download_file(self, relative_path, file_size, peers):
        """Download một file trong folder."""
        try:
            self.downloaded_files[relative_path] = []
            self.split_file_owners(peers, relative_path, file_size)

            if self.downloaded_files.get(relative_path):
                sorted_chunks = sorted(
                    self.downloaded_files[relative_path],
                    key=lambda x: x['range'][0]
                )

                # Ghép file từ các chunks
                output_path = os.path.join(self.repo_folder, relative_path)
                with open(output_path, 'wb') as f:
                    for chunk in sorted_chunks:
                        if chunk.get('encoding') == 'base64':
                            import base64
                            data = base64.b64decode(chunk['data'])
                        else:
                            data = chunk['data']
                        f.write(data)
                return True
            return False
        except Exception as e:
            print(f"Lỗi khi tải file {relative_path}: {e}")
            return False


if __name__ == "__main__":
    client = Client(peer_id="peer1", port=6001, client_folder="client1")
    client.cmd_interface()
