from uuid import uuid4

from services.ingestion_worker.chunkers.fixed_size import FixedSizeChunker
from services.ingestion_worker.schemas.document import (
    DocumentPage,
    ParsedDocument,
)


def make_document() -> ParsedDocument:
    # Repeated text ensures multiple chunks per page and deliberately
    # creates identical content on two distinct pages.
    paragraph = "Distributed ingestion requires reliable message processing. "
    text = paragraph * 30

    return ParsedDocument(
        document_id=uuid4(),
        file_name="test.pdf",
        pages=[
            DocumentPage(page_number=1, text=text),
            DocumentPage(page_number=2, text=text),
        ],
    )


def ids(chunks):
    return [chunk.chunk_id for chunk in chunks]


def main():
    document = make_document()
    chunker = FixedSizeChunker(chunk_size=64, chunk_overlap=8)
    original = chunker.chunk(document)

    assert len(original) > 2, "Test requires multiple chunks"
    original_ids = set(ids(original))

    # Test 1: Same document and configuration, including a new instance.
    repeated = chunker.chunk(document)
    recreated = FixedSizeChunker(
        chunk_size=64, chunk_overlap=8
    ).chunk(document)

    assert ids(original) == ids(repeated) == ids(recreated)
    assert [c.text for c in original] == [c.text for c in repeated]
    print("PASS 1: Identical chunk IDs on repeated chunking")

    # Test 2: Every chunk occurrence has a unique ID.
    assert len(original_ids) == len(original)
    print("PASS 2: All chunk IDs within the document are unique")

    # Test 3: Same text and configuration, but a different document ID.
    other_document = document.model_copy(
        update={"document_id": uuid4()}
    )
    other_chunks = chunker.chunk(other_document)

    assert [c.text for c in original] == [c.text for c in other_chunks]
    assert original_ids.isdisjoint(ids(other_chunks))
    print("PASS 3: Different document IDs produce different chunk IDs")

    # Test 4: Change each chunking parameter independently.
    for size, overlap in [(80, 8), (64, 16)]:
        changed_chunks = FixedSizeChunker(
            chunk_size=size, chunk_overlap=overlap
        ).chunk(document)

        assert changed_chunks, "Changed configuration produced no chunks"
        assert original_ids.isdisjoint(ids(changed_chunks)), (
            f"Chunk IDs overlap with configuration {size=}, {overlap=}"
        )

    print("PASS 4: Changing chunk size or overlap changes chunk IDs")

    # Test 5: Identical text on different pages preserves occurrences.
    page_1 = [c for c in original if c.page_numbers == [1]]
    page_2 = [c for c in original if c.page_numbers == [2]]

    assert len(page_1) > 1 and len(page_2) > 1
    assert [c.text for c in page_1] == [c.text for c in page_2]
    assert set(ids(page_1)).isdisjoint(ids(page_2))
    print("PASS 5: Identical text on different pages has distinct IDs")

    print("\nAll five deterministic chunk ID tests passed!")


if __name__ == "__main__":
    main()
