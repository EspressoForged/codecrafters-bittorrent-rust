use anyhow::Result;
use assert_cmd::Command;
use predicates::prelude::*;

fn get_cli_command() -> Command {
    Command::cargo_bin("codecrafters-bittorrent").unwrap()
}

#[test]
fn test_milestone_2_info() -> Result<()> {
    let mut cmd = get_cli_command();
    cmd.arg("info").arg("sample.torrent");

    let expected_output = [
        "Tracker URL: http://bittorrent-test-tracker.codecrafters.io/announce",
        "Length: 92063",
        "Info Hash: d69f91e6b2ae4c542468d1073a71d4ea13879a7f",
        "Piece Length: 32768",
        "Piece Hashes:",
        "e876f67a2a8886e8f36b136726c30fa29703022d",
        "6e2275e604a0766656736e81ff10b55204ad8d35",
        "f00d937a0213df1982bc8d097227ad9e909acc17",
        "", // Final newline
    ]
    .join("\n");

    cmd.assert()
        .success()
        .stdout(predicate::eq(expected_output));
    Ok(())
}
