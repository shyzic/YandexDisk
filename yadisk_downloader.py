import argparse
import hashlib
import json
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from urllib.parse import unquote

import requests
from tqdm import tqdm

# ═══════════════════════════════════════════════════════════════════════════════
# КОНФИГУРАЦИЯ
# ═══════════════════════════════════════════════════════════════════════════════

DEFAULT_THREADS = 16
DEFAULT_CHUNK_SIZE = 10 * 1024 * 1024  # 10 MB на чанк
BUFFER_SIZE = 1024 * 1024  # 1 MB буфер записи
MAX_RETRIES = 5
RETRY_DELAY = 2
CONNECTION_TIMEOUT = 30
READ_TIMEOUT = 60

# ═══════════════════════════════════════════════════════════════════════════════
# КЛАССЫ И СТРУКТУРЫ
# ═══════════════════════════════════════════════════════════════════════════════


@dataclass
class DownloadChunk:
    """Информация о части файла для скачивания"""
    index: int
    start: int
    end: int
    path: str
    downloaded: int = 0
    completed: bool = False


@dataclass
class DownloadState:
    """Состояние загрузки для докачки"""
    url: str
    file_name: str
    file_size: int
    chunks: list
    md5: Optional[str] = None


class Colors:
    """ANSI цвета для терминала"""
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    BOLD = '\033[1m'
    END = '\033[0m'

    @classmethod
    def disable(cls):
        cls.HEADER = cls.BLUE = cls.CYAN = cls.GREEN = ''
        cls.YELLOW = cls.RED = cls.BOLD = cls.END = ''


class SpeedTracker:
    """Отслеживание скорости с усреднением"""
    def __init__(self, window_size: int = 50):
        self.samples = []
        self.window_size = window_size
        self.lock = threading.Lock()
        self.last_time = time.time()
        self.last_bytes = 0

    def update(self, total_bytes: int) -> float:
        now = time.time()
        with self.lock:
            elapsed = now - self.last_time
            if elapsed > 0.1:
                speed = (total_bytes - self.last_bytes) / elapsed
                self.samples.append(speed)
                if len(self.samples) > self.window_size:
                    self.samples.pop(0)
                self.last_time = now
                self.last_bytes = total_bytes
        return self.get_speed()

    def get_speed(self) -> float:
        with self.lock:
            if not self.samples:
                return 0
            return sum(self.samples) / len(self.samples)


# ═══════════════════════════════════════════════════════════════════════════════
# УТИЛИТЫ
# ═══════════════════════════════════════════════════════════════════════════════


def format_size(size: int) -> str:
    """Форматирование размера файла"""
    for unit in ['Б', 'КБ', 'МБ', 'ГБ', 'ТБ']:
        if abs(size) < 1024:
            return f"{size:.2f} {unit}"
        size /= 1024
    return f"{size:.2f} ПБ"


def format_time(seconds: float) -> str:
    """Форматирование времени"""
    if seconds < 0 or seconds == float('inf'):
        return "∞"
    hours, remainder = divmod(int(seconds), 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}ч {minutes}м {secs}с"
    if minutes:
        return f"{minutes}м {secs}с"
    return f"{secs}с"


def print_banner():
    """Вывод баннера"""
    banner = f"""
{Colors.CYAN}╔══════════════════════════════════════════════════════════════╗
║  {Colors.BOLD}YANDEX DISK FAST DOWNLOADER by shyzic{Colors.END}{Colors.CYAN}                       ║
╚══════════════════════════════════════════════════════════════╝{Colors.END}
"""
    print(banner)


def print_info(msg: str):
    print(f"{Colors.BLUE}[ℹ]{Colors.END} {msg}")


def print_success(msg: str):
    print(f"{Colors.GREEN}[✓]{Colors.END} {msg}")


def print_warning(msg: str):
    print(f"{Colors.YELLOW}[⚠]{Colors.END} {msg}")


def print_error(msg: str):
    print(f"{Colors.RED}[✗]{Colors.END} {msg}")


# ═══════════════════════════════════════════════════════════════════════════════
# ОСНОВНОЙ КЛАСС ЗАГРУЗЧИКА
# ═══════════════════════════════════════════════════════════════════════════════


class YandexDiskDownloader:
    def __init__(
        self,
        link: str,
        download_dir: str,
        threads: int = DEFAULT_THREADS,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        verify_hash: bool = True
    ):
        self.public_link = link
        self.download_dir = Path(download_dir)
        self.threads = threads
        self.chunk_size = chunk_size
        self.verify_hash = verify_hash
        
        self.download_url: Optional[str] = None
        self.file_name: Optional[str] = None
        self.file_size: int = 0
        self.file_md5: Optional[str] = None
        self.supports_ranges: bool = False
        
        self.chunks: list[DownloadChunk] = []
        self.downloaded_bytes = 0
        self.bytes_lock = threading.Lock()
        self.speed_tracker = SpeedTracker()
        self.stop_event = threading.Event()
        self.state_file: Optional[Path] = None
        
        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=threads,
            pool_maxsize=threads * 2,
            max_retries=0
        )
        self.session.mount('http://', adapter)
        self.session.mount('https://', adapter)

    def get_download_url(self) -> str:
        """Получение прямой ссылки через API Яндекс.Диска"""
        api_url = "https://cloud-api.yandex.net/v1/disk/public/resources/download"
        
        for attempt in range(MAX_RETRIES):
            try:
                response = self.session.get(
                    api_url,
                    params={"public_key": self.public_link},
                    timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT)
                )
                response.raise_for_status()
                data = response.json()
                return data["href"]
            except requests.exceptions.RequestException as e:
                if attempt < MAX_RETRIES - 1:
                    print_warning(f"Попытка {attempt + 1}/{MAX_RETRIES}: {e}")
                    time.sleep(RETRY_DELAY * (attempt + 1))
                else:
                    raise RuntimeError(f"Не удалось получить ссылку: {e}")

    def get_file_info(self):
        """Получение информации о файле"""
        print_info("Получение информации о файле...")
        
        self.download_url = self.get_download_url()
        
        if "filename=" in self.download_url:
            self.file_name = unquote(
                self.download_url.split("filename=")[1].split("&")[0]
            )
        else:
            self.file_name = "downloaded_file"
        
        for attempt in range(MAX_RETRIES):
            try:
                response = self.session.head(
                    self.download_url,
                    allow_redirects=True,
                    timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT)
                )
                response.raise_for_status()
                
                self.file_size = int(response.headers.get('Content-Length', 0))
                self.supports_ranges = response.headers.get('Accept-Ranges') == 'bytes'
                self.file_md5 = response.headers.get('Etag', '').strip('"')
                
                if not self.file_size:
                    response = self.session.get(
                        self.download_url,
                        headers={'Range': 'bytes=0-0'},
                        stream=True,
                        timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT)
                    )
                    content_range = response.headers.get('Content-Range', '')
                    if '/' in content_range:
                        self.file_size = int(content_range.split('/')[-1])
                        self.supports_ranges = True
                    response.close()
                break
            except requests.exceptions.RequestException as e:
                if attempt < MAX_RETRIES - 1:
                    time.sleep(RETRY_DELAY)
                else:
                    raise RuntimeError(f"Не удалось получить информацию о файле: {e}")
        
        print_success(f"Файл: {Colors.BOLD}{self.file_name}{Colors.END}")
        print_info(f"Размер: {Colors.BOLD}{format_size(self.file_size)}{Colors.END}")
        print_info(f"Поддержка Range: {'Да ✓' if self.supports_ranges else 'Нет ✗'}")

    def create_chunks(self):
        """Создание списка чанков для скачивания"""
        self.chunks = []
        chunks_dir = self.download_dir / f".{self.file_name}.parts"
        chunks_dir.mkdir(parents=True, exist_ok=True)
        
        if not self.supports_ranges or self.file_size == 0:
            self.chunks.append(DownloadChunk(
                index=0,
                start=0,
                end=self.file_size - 1 if self.file_size else 0,
                path=str(chunks_dir / "part_0")
            ))
            return
        
        num_chunks = max(1, self.file_size // self.chunk_size)
        num_chunks = min(num_chunks, self.threads * 4)
        
        actual_chunk_size = self.file_size // num_chunks
        
        for i in range(num_chunks):
            start = i * actual_chunk_size
            end = (i + 1) * actual_chunk_size - 1 if i < num_chunks - 1 else self.file_size - 1
            
            self.chunks.append(DownloadChunk(
                index=i,
                start=start,
                end=end,
                path=str(chunks_dir / f"part_{i}")
            ))
        
        print_info(f"Разбито на {len(self.chunks)} частей по ~{format_size(actual_chunk_size)}")

    def save_state(self):
        """Сохранение состояния для докачки"""
        if not self.state_file:
            return
        
        state = DownloadState(
            url=self.download_url,
            file_name=self.file_name,
            file_size=self.file_size,
            chunks=[{
                'index': c.index,
                'start': c.start,
                'end': c.end,
                'path': c.path,
                'downloaded': c.downloaded,
                'completed': c.completed
            } for c in self.chunks],
            md5=self.file_md5
        )
        
        with open(self.state_file, 'w') as f:
            json.dump(state.__dict__, f, indent=2)

    def load_state(self) -> bool:
        """Загрузка состояния для докачки"""
        if not self.state_file or not self.state_file.exists():
            return False
        
        try:
            with open(self.state_file, 'r') as f:
                data = json.load(f)
            
            self.download_url = data['url']
            self.file_name = data['file_name']
            self.file_size = data['file_size']
            self.file_md5 = data.get('md5')
            self.supports_ranges = True
            
            self.chunks = [
                DownloadChunk(**chunk) for chunk in data['chunks']
            ]
            
            for chunk in self.chunks:
                if Path(chunk.path).exists():
                    actual_size = Path(chunk.path).stat().st_size
                    expected_size = chunk.end - chunk.start + 1
                    if actual_size == expected_size:
                        chunk.completed = True
                        chunk.downloaded = actual_size
                    else:
                        chunk.downloaded = actual_size
                        chunk.completed = False
                else:
                    chunk.downloaded = 0
                    chunk.completed = False
            
            self.downloaded_bytes = sum(c.downloaded for c in self.chunks)
            return True
        except Exception as e:
            print_warning(f"Не удалось загрузить состояние: {e}")
            return False

    def download_chunk(self, chunk: DownloadChunk) -> bool:
        """Скачивание одного чанка"""
        if chunk.completed:
            return True
        
        headers = {}
        mode = 'wb'
        
        if chunk.downloaded > 0 and Path(chunk.path).exists():
            headers['Range'] = f'bytes={chunk.start + chunk.downloaded}-{chunk.end}'
            mode = 'ab'
        elif self.supports_ranges and self.file_size > 0:
            headers['Range'] = f'bytes={chunk.start}-{chunk.end}'
        
        for attempt in range(MAX_RETRIES):
            if self.stop_event.is_set():
                return False
            
            try:
                response = self.session.get(
                    self.download_url,
                    headers=headers,
                    stream=True,
                    timeout=(CONNECTION_TIMEOUT, READ_TIMEOUT)
                )
                response.raise_for_status()
                
                with open(chunk.path, mode) as f:
                    for data in response.iter_content(chunk_size=BUFFER_SIZE):
                        if self.stop_event.is_set():
                            return False
                        
                        f.write(data)
                        size = len(data)
                        chunk.downloaded += size
                        
                        with self.bytes_lock:
                            self.downloaded_bytes += size
                
                chunk.completed = True
                return True
                
            except requests.exceptions.RequestException as e:
                if attempt < MAX_RETRIES - 1 and not self.stop_event.is_set():
                    time.sleep(RETRY_DELAY * (attempt + 1))
                    if chunk.downloaded > 0:
                        headers['Range'] = f'bytes={chunk.start + chunk.downloaded}-{chunk.end}'
                        mode = 'ab'
                else:
                    print_error(f"Ошибка чанка {chunk.index}: {e}")
                    return False
        
        return False

    def merge_chunks(self, output_path: Path) -> bool:
        """Объединение чанков в итоговый файл"""
        print_info("Объединение частей...")
        
        try:
            with open(output_path, 'wb') as out_file:
                for chunk in sorted(self.chunks, key=lambda x: x.index):
                    chunk_path = Path(chunk.path)
                    if not chunk_path.exists():
                        print_error(f"Часть {chunk.index} не найдена!")
                        return False
                    
                    with open(chunk_path, 'rb') as chunk_file:
                        while True:
                            data = chunk_file.read(BUFFER_SIZE)
                            if not data:
                                break
                            out_file.write(data)
            
            return True
        except Exception as e:
            print_error(f"Ошибка объединения: {e}")
            return False

    def verify_file(self, file_path: Path) -> bool:
        """Проверка целостности файла"""
        if not self.verify_hash or not self.file_md5:
            return True
        
        print_info("Проверка целостности файла...")
        
        md5 = hashlib.md5()
        with open(file_path, 'rb') as f:
            for chunk in iter(lambda: f.read(BUFFER_SIZE), b''):
                md5.update(chunk)
        
        calculated = md5.hexdigest()
        if calculated.lower() == self.file_md5.lower():
            print_success("Контрольная сумма совпадает ✓")
            return True
        else:
            print_warning(f"Контрольная сумма не совпадает (ожидалось: {self.file_md5}, получено: {calculated})")
            return True
    def cleanup(self):
        """Очистка временных файлов"""
        chunks_dir = self.download_dir / f".{self.file_name}.parts"
        
        try:
            for chunk in self.chunks:
                chunk_path = Path(chunk.path)
                if chunk_path.exists():
                    chunk_path.unlink()
            
            if chunks_dir.exists():
                chunks_dir.rmdir()
            
            if self.state_file and self.state_file.exists():
                self.state_file.unlink()
        except Exception:
            pass

    def download(self) -> bool:
        """Основной метод скачивания"""
        start_time = time.time()
        output_path = self.download_dir / self.file_name if self.file_name else None
        
        def signal_handler(sig, frame):
            print_warning("\nПрерывание! Сохранение состояния...")
            self.stop_event.set()
            self.save_state()
            sys.exit(1)
        
        signal.signal(signal.SIGINT, signal_handler)
        
        self.download_dir.mkdir(parents=True, exist_ok=True)
        
        resumed = False
        self.state_file = self.download_dir / f".{Path(self.public_link).name}.state"
        
        if self.state_file.exists():
            if self.load_state():
                already_downloaded = sum(c.downloaded for c in self.chunks)
                if already_downloaded > 0:
                    print_success(f"Продолжение загрузки: {format_size(already_downloaded)} уже скачано")
                    resumed = True
                    output_path = self.download_dir / self.file_name
        
        if not resumed:
            self.get_file_info()
            output_path = self.download_dir / self.file_name
            
            if output_path.exists() and output_path.stat().st_size == self.file_size:
                print_success(f"Файл уже полностью скачан: {output_path}")
                return True
            
            self.create_chunks()
            self.save_state()
        
        pending_chunks = [c for c in self.chunks if not c.completed]
        total_to_download = sum(c.end - c.start + 1 - c.downloaded for c in pending_chunks)
        
        if not pending_chunks:
            print_success("Все части уже скачаны!")
        else:
            print_info(f"Скачивание {len(pending_chunks)} частей ({format_size(total_to_download)})...")
            print_info(f"Потоков: {Colors.BOLD}{min(self.threads, len(pending_chunks))}{Colors.END}")
            
            pbar = tqdm(
                total=self.file_size,
                initial=self.downloaded_bytes,
                unit='B',
                unit_scale=True,
                unit_divisor=1024,
                bar_format='{desc}: {percentage:3.1f}%|{bar:30}| {n_fmt}/{total_fmt} [{rate_fmt}] ETA: {remaining}',
                desc="⬇ Скачивание",
                colour='cyan'
            )
            
            with ThreadPoolExecutor(max_workers=self.threads) as executor:
                futures = {
                    executor.submit(self.download_chunk, chunk): chunk 
                    for chunk in pending_chunks
                }
                
                last_bytes = self.downloaded_bytes
                
                while futures:
                    current_bytes = self.downloaded_bytes
                    if current_bytes > last_bytes:
                        pbar.update(current_bytes - last_bytes)
                        last_bytes = current_bytes
                    
                    done = [f for f in futures if f.done()]
                    for future in done:
                        chunk = futures.pop(future)
                        try:
                            success = future.result()
                            if not success and not self.stop_event.is_set():
                                print_error(f"Не удалось скачать часть {chunk.index}")
                        except Exception as e:
                            print_error(f"Ошибка части {chunk.index}: {e}")
                    
                    self.save_state()
                    
                    if self.stop_event.is_set():
                        break
                    
                    time.sleep(0.1)
            
            pbar.update(self.downloaded_bytes - last_bytes)
            pbar.close()
        
        if self.stop_event.is_set():
            print_warning("Загрузка прервана. Можно продолжить позже.")
            return False
        
        if not all(c.completed for c in self.chunks):
            print_error("Не все части скачаны!")
            self.save_state()
            return False
        
        if len(self.chunks) > 1:
            if not self.merge_chunks(output_path):
                return False
        else:
            chunk_path = Path(self.chunks[0].path)
            if chunk_path.exists():
                chunk_path.rename(output_path)
        
        self.verify_file(output_path)
        
        self.cleanup()
        
        elapsed = time.time() - start_time
        speed = self.file_size / elapsed if elapsed > 0 else 0
        
        print()
        print(f"{Colors.GREEN}{'═' * 60}{Colors.END}")
        print_success(f"Загрузка завершена!")
        print_info(f"Файл: {Colors.BOLD}{output_path}{Colors.END}")
        print_info(f"Размер: {format_size(self.file_size)}")
        print_info(f"Время: {format_time(elapsed)}")
        print_info(f"Средняя скорость: {format_size(int(speed))}/с")
        print(f"{Colors.GREEN}{'═' * 60}{Colors.END}")
        
        return True


# ═══════════════════════════════════════════════════════════════════════════════
# ТОЧКА ВХОДА
# ═══════════════════════════════════════════════════════════════════════════════


def main():
    parser = argparse.ArgumentParser(
        description='Быстрое многопоточное скачивание с Яндекс.Диска',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Примеры:
  %(prog)s -l "https://disk.yandex.ru/d/xxx" -d ./downloads
  %(prog)s -l "https://disk.yandex.ru/d/xxx" -d ./downloads -t 32
  %(prog)s -l "https://disk.yandex.ru/d/xxx" -d ./downloads --no-verify
        """
    )
    
    parser.add_argument(
        '-l', '--link',
        type=str,
        required=True,
        help='Публичная ссылка на файл Яндекс.Диска'
    )
    parser.add_argument(
        '-d', '--download-dir',
        type=str,
        default='.',
        help='Директория для сохранения (по умолчанию: текущая)'
    )
    parser.add_argument(
        '-t', '--threads',
        type=int,
        default=DEFAULT_THREADS,
        help=f'Количество потоков (по умолчанию: {DEFAULT_THREADS})'
    )
    parser.add_argument(
        '-c', '--chunk-size',
        type=int,
        default=DEFAULT_CHUNK_SIZE // (1024 * 1024),
        help=f'Размер чанка в МБ (по умолчанию: {DEFAULT_CHUNK_SIZE // (1024 * 1024)})'
    )
    parser.add_argument(
        '--no-verify',
        action='store_true',
        help='Отключить проверку контрольной суммы'
    )
    parser.add_argument(
        '--no-color',
        action='store_true',
        help='Отключить цветной вывод'
    )
    
    args = parser.parse_args()
    
    if args.no_color:
        Colors.disable()
    
    print_banner()
    
    try:
        downloader = YandexDiskDownloader(
            link=args.link,
            download_dir=args.download_dir,
            threads=args.threads,
            chunk_size=args.chunk_size * 1024 * 1024,
            verify_hash=not args.no_verify
        )
        
        success = downloader.download()
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        print_warning("\nПрервано пользователем")
        sys.exit(1)
    except Exception as e:
        print_error(f"Ошибка: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
