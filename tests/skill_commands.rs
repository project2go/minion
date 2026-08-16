//! Slash commands, against the skills this repository actually ships.
//!
//! The unit tests use libraries built in memory. This one goes through the
//! public API with the real `./skills` directory, because the thing an operator
//! types first -- `/incident-triage` -- has to work against the files, the
//! defaults, and the names as shipped, not against a fixture that agrees with
//! the code.

use minion::Config;
use minion::config::SkillsConfig;
use minion::skills::SkillLibrary;

fn shipped() -> SkillLibrary {
    let config = SkillsConfig {
        dirs: vec![concat!(env!("CARGO_MANIFEST_DIR"), "/skills").to_string()],
        ..SkillsConfig::default()
    };
    let library = SkillLibrary::load(&config);
    assert!(!library.is_empty(), "the repository ships skills");
    library
}

#[test]
fn every_shipped_skill_is_reachable_as_a_command() {
    let library = shipped();

    for name in library.names() {
        let expansion = library.expand_invocations(&format!("/{name} do the thing"));
        assert_eq!(
            expansion.invoked,
            vec![name.clone()],
            "`/{name}` did not resolve"
        );
        assert!(
            expansion.prompt.contains("do the thing"),
            "the task after the command survives: {}",
            expansion.prompt
        );
    }
}

#[test]
fn the_command_carries_the_real_runbook_into_the_prompt() {
    let library = shipped();
    let expansion =
        library.expand_invocations("/incident-triage checkout is 500ing since the 14:20 deploy");

    assert_eq!(expansion.invoked, vec!["incident-triage"]);
    // Text from skills/incident-triage/SKILL.md, not from a fixture.
    assert!(
        expansion
            .prompt
            .contains("Establish the symptom before the cause"),
        "{}",
        expansion.prompt
    );
    assert!(
        expansion.prompt.contains("checkout is 500ing"),
        "{}",
        expansion.prompt
    );
    assert!(
        !expansion.prompt.contains("REPORT"),
        "an uninvoked procedure stays out: {}",
        expansion.prompt
    );
}

#[test]
fn a_prompt_full_of_paths_is_not_a_prompt_full_of_commands() {
    let library = shipped();
    let prompt = "tail /var/log/minion.log, then read ./skills/incident-triage/SKILL.md";
    let expansion = library.expand_invocations(prompt);

    assert!(expansion.is_empty(), "{expansion:?}");
    assert_eq!(expansion.prompt, prompt);
}

#[test]
fn the_default_configuration_has_commands_switched_on() {
    // What the README promises out of the box.
    let config = Config::default();
    assert!(config.skills.enabled);
    assert!(config.skills.slash_commands);
}
