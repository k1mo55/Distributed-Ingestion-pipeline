from pathlib import Path
from uuid import uuid4

from services.ingestion_worker.parsers.pypdf import PypdfParser
from services.ingestion_worker.chunkers.fixed_size import FixedSizeChunker


def main():
    parser = PypdfParser()
    chunker = FixedSizeChunker(
        chunk_size=256,
        chunk_overlap=32
    )

    file_path = Path("corpus.pdf")
    document_id = uuid4()

    document = parser.parse(
        file_path=file_path,
        document_id=document_id,
        file_name=file_path.name
    )

    print(f"Document ID: {document.document_id}")
    print(f"File name: {document.file_name}")
    print(f"Total pages: {len(document.pages)}")

    chunks = chunker.chunk(document)

    print(f"Total chunks: {len(chunks)}")

    for chunk in chunks[:3]:
        print("\n" + "=" * 50)
        print(f"Chunk ID: {chunk.chunk_id}")
        print(f"Document ID: {chunk.document_id}")
        print(f"Page numbers: {chunk.page_numbers}")
        print(f"Text:\n{chunk.text}")


if __name__ == "__main__":
    main()