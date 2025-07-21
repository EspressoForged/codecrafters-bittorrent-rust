use anyhow::Result;
use assert_cmd::Command;
use predicates::prelude::*; // Use the prelude for easy access to traits and functions.

/// A helper function to get the path to the compiled binary.
fn get_cli_command() -> Command {
    Command::cargo_bin("codecrafters-bittorrent").unwrap()
}

#[test]
fn test_milestone_0_runs_without_args() -> Result<()> {
    let mut cmd = get_cli_command();

    // Running without any arguments should fail because a subcommand is required,
    // and clap will print the help message to stderr.
    let output = cmd.assert().failure();

    // Check that the stderr output contains the usage information from clap.
    // The `contains` function is brought into scope by the `prelude` import.
    output.stderr(predicate::str::contains(
        "Usage: codecrafters-bittorrent <COMMAND>",
    ));

    Ok(())
}
