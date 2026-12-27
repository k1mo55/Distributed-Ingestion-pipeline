from shared.utils.hashing import compute_file_hash

with open("corpus.pdf", "rb") as file:
    first_hash = compute_file_hash(file)
    second_hash = compute_file_hash(file)

    print(first_hash)
    print(second_hash)

    assert first_hash == second_hash
    assert file.tell() == 0