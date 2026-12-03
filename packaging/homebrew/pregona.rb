# Draft Homebrew formula. Fill in `url` and `sha256` from a published release
# before submitting to a tap.
class Pregona < Formula
  desc "Post new feed items to Bluesky, Mastodon, Threads, Telegram, Discord and X"
  homepage "https://github.com/ghzelle/pregona"
  url "https://github.com/ghzelle/pregona/archive/refs/tags/v0.1.0.tar.gz"
  sha256 "0000000000000000000000000000000000000000000000000000000000000000"
  license "Apache-2.0"
  head "https://github.com/ghzelle/pregona.git", branch: "main"

  depends_on "rust" => :build

  def install
    system "cargo", "install", *std_cargo_args(path: "crates/cli")
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/pregona --version")
    system bin/"pregona", "init"
    assert_path_exists testpath/"pipes/example.yaml"
    output = shell_output("#{bin}/pregona check --no-auth")
    assert_match "pipe file(s) OK", output
  end
end
