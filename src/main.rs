use clap::Parser;

fn main() -> anyhow::Result<()> {
    xrpl_light_events::cli::Cli::parse().run()
}
