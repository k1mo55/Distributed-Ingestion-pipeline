import hashlib

from typing import BinaryIO

def compute_file_hash( file: BinaryIO, block_size: int = 1024 * 1024 ) -> str:
    hasher = hashlib.sha256()

    file.seek(0)
    try:
        while block := file.read(block_size):
            hasher.update(block)

        return hasher.hexdigest()
    finally:
        file.seek(0)
        
def calculate_text_hash(text: str) -> str:
    
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
