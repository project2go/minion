//! Configuration through the environment, in its own process.
//!
//! Environment variables are process-global, so these live outside the unit
//! tests rather than racing them. What is being pinned down is the shape an
//! operator writes in a compose file: a list-valued setting has to survive the
//! trip through `MINION_*` or the documented deployment is wrong.

use minion::Config;

#[test]
fn a_list_of_skill_directories_can_be_set_from_the_environment() {
    // SAFETY: this test binary contains exactly one test, so nothing else is
    // reading the environment concurrently.
    unsafe {
        std::env::set_var("MINION_SKILLS__DIRS", "[/skills,/etc/minion/skills]");
        std::env::set_var("MINION_LLM__API_KEY", "sk-test");
    }

    let config = Config::from_figment(Config::figment_at("does-not-exist.toml"))
        .expect("the environment layer must produce a valid config");

    assert_eq!(config.skills.dirs, vec!["/skills", "/etc/minion/skills"]);
    assert!(config.skills.enabled);
}
