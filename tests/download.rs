use anyhow::Result;
use assert_cmd::Command;
use sha1::Digest;
use tempfile::NamedTempFile;

use codecrafters_bittorrent::utils::hex; 

fn get_cli_command() -> Command {
    Command::cargo_bin("codecrafters-bittorrent").unwrap()
}

#[test]
fn test_milestone_5_download_piece() -> Result<()> {
    // Create a temporary file to store the downloaded piece.
    let temp_file = NamedTempFile::new()?;
    let output_path = temp_file.path();

    let mut cmd = get_cli_command();
    cmd.arg("download_piece")
        .arg("-o")
        .arg(output_path)
        .arg("sample.torrent")
        .arg("0"); // Download piece 0

    cmd.assert().success();

    // Verify the downloaded piece.
    // The expected hash of piece 0 is d69f91e6b2ae4c542468d1073a71d4ea13879a7f.
    // Let's verify against the known hash of the first piece of sample.torrent.
    let piece_data = std::fs::read(output_path)?;
    let mut hasher = sha1::Sha1::new();
    hasher.update(&piece_data);
    let piece_hash = hasher.finalize();

    let expected_hash_hex = "e876f67a2a8886e8f36b136726c30fa29703022d";
    assert_eq!(
        hex::encode(piece_hash),
        expected_hash_hex,
        "Downloaded piece hash does not match the expected hash."
    );

    Ok(())
}