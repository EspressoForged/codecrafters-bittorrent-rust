use anyhow::Result;
use assert_cmd::Command;
use predicates::prelude::*;

fn get_cli_command() -> Command {
    Command::cargo_bin("codecrafters-bittorrent").unwrap()
}

#[test]
fn test_milestone_1_decode_string() -> Result<()> {
    let mut cmd = get_cli_command();
    cmd.arg("decode").arg("5:hello");
    cmd.assert().success().stdout(predicate::eq("\"hello\"\n"));
    Ok(())
}

#[test]
fn test_milestone_1_decode_integer() -> Result<()> {
    let mut cmd = get_cli_command();
    cmd.arg("decode").arg("i52e");
    cmd.assert().success().stdout(predicate::eq("52\n"));
    Ok(())
}

#[test]
fn test_milestone_1_decode_list() -> Result<()> {
    let mut cmd = get_cli_command();
    cmd.arg("decode").arg("l5:helloi52ee");
    cmd.assert()
        .success()
        .stdout(predicate::eq("[\"hello\",52]\n"));
    Ok(())
}

#[test]
fn test_milestone_1_decode_dictionary() -> Result<()> {
    let mut cmd = get_cli_command();
    cmd.arg("decode").arg("d3:foo3:bar5:helloi52ee");
    cmd.assert()
        .success()
        .stdout(predicate::eq("{\"foo\":\"bar\",\"hello\":52}\n"));
    Ok(())
}
