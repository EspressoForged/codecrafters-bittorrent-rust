use anyhow::Result;
use assert_cmd::Command;
use predicates::prelude::*;

fn get_cli_command() -> Command {
    Command::cargo_bin("codecrafters-bittorrent").unwrap()
}

// The test suite will provide a live magnet link, so these tests are
// difficult to run locally without a mock environment. We will rely on
// the external test suite for full validation, but we can add a basic
// parsing test.

#[test]
fn test_milestone_7_magnet_parse_local() -> Result<()> {
    let magnet_link = "magnet:?xt=urn:btih:d69f91e6b2ae4c542468d1073a71d4ea13879a7f&dn=sample.txt&tr=http://bittorrent-test-tracker.codecrafters.io/announce";
    let mut cmd = get_cli_command();
    cmd.arg("magnet_parse").arg(magnet_link);

    let expected_output = [
        "Info Hash: d69f91e6b2ae4c542468d1073a71d4ea13879a7f",
        "Tracker URL: http://bittorrent-test-tracker.codecrafters.io/announce",
        "", // Final newline
    ]
    .join("\n");

    cmd.assert()
        .success()
        .stdout(predicate::eq(expected_output));
    Ok(())
}
