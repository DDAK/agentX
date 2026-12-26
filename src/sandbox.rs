use std::path::Path;

use anyhow::Result;

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use anyhow::{anyhow, bail, ensure, Context};
    use base64::{engine::general_purpose::STANDARD, Engine};
    use percent_encoding::percent_decode_str;
    use reqwest::Url;
    use rustix::fs::{memfd_create, open, openat2, MemfdFlags, Mode, OFlags, ResolveFlags};
    use serde_json::{json, Value};
    use std::{
        env,
        ffi::OsStr,
        fs::File,
        io::{Seek, Write},
        os::fd::AsRawFd,
        path::{Component, PathBuf},
        process::Stdio,
        time::Duration,
    };
    use tokio::{
        fs,
        io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
        process::{ChildStdin, ChildStdout, Command},
        time::timeout,
    };

    const MAX_OUTPUT: usize = 64 * 1024;
    const MAX_ASSET: u64 = 8 * 1024 * 1024;
    const MAX_ASSET_BYTES: u64 = 32 * 1024 * 1024;
    const DEADLINE: Duration = Duration::from_secs(20);
    const ORIGIN: &str = "http://workspace.invalid";

    fn confined() -> Result<Command> {
        let mut cmd = Command::new("/usr/bin/bwrap");
        cmd.env_clear().current_dir("/").kill_on_drop(true).args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--die-with-parent",
            "--new-session",
            "--clearenv",
            "--cap-drop",
            "ALL",
            "--hostname",
            "agentx",
            "--ro-bind",
            "/usr/bin",
            "/usr/bin",
            "--ro-bind",
            "/usr/lib",
            "/usr/lib",
            "--ro-bind-try",
            "/usr/lib64",
            "/usr/lib64",
            "--symlink",
            "usr/bin",
            "/bin",
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib64",
            "/lib64",
            "--proc",
            "/proc",
            "--remount-ro",
            "/proc",
            "--dev",
            "/dev",
            "--remount-ro",
            "/dev",
            "--dir",
            "/dev/shm",
            "--size",
            "33554432",
            "--tmpfs",
            "/dev/shm",
            "--size",
            "134217728",
            "--tmpfs",
            "/tmp",
            "--dir",
            "/tmp/home",
            "--chmod",
            "0700",
            "/tmp/home",
            "--setenv",
            "HOME",
            "/tmp/home",
            "--setenv",
            "PATH",
            "/usr/bin:/bin",
            "--setenv",
            "LANG",
            "C.UTF-8",
        ]);
        let filter = inherit(&mut cmd, syscall_filter()?);
        cmd.arg("--seccomp").arg(filter);
        Ok(cmd)
    }

    fn inherit(cmd: &mut Command, file: File) -> String {
        let fd = file.as_raw_fd().to_string();
        // Clear close-on-exec only in the forked launcher, never in the multithreaded host.
        unsafe {
            cmd.pre_exec(move || {
                rustix::io::fcntl_setfd(&file, rustix::io::FdFlags::empty())?;
                Ok(())
            });
        }
        fd
    }

    fn syscall_filter() -> Result<File> {
        // Linux seccomp_data offsets and native audit ABIs. Fail closed for compat ABIs.
        let (abi, socket, blocked): (u32, u32, &[u32]) = match env::consts::ARCH {
            "x86_64" => (0xc000003e, 41, &[248, 249, 250, 298, 321, 323]),
            "aarch64" => (0xc00000b7, 198, &[217, 218, 219, 241, 280, 282]),
            _ => bail!("unsupported sandbox CPU architecture"),
        };
        const LOAD_WORD: u16 = 0x20;
        const JUMP_EQ: u16 = 0x15;
        const JUMP_BITS_SET: u16 = 0x45;
        const RETURN: u16 = 0x06;
        const KILL: u32 = 0x80000000;
        const EPERM: u32 = 0x00050001;
        const ALLOW: u32 = 0x7fff0000;
        let mut filter = File::from(memfd_create("agentx-seccomp", MemfdFlags::CLOEXEC)?);
        let mut instruction = |code: u16, yes: u8, no: u8, operand: u32| -> std::io::Result<()> {
            filter.write_all(&code.to_ne_bytes())?;
            filter.write_all(&[yes, no])?;
            filter.write_all(&operand.to_ne_bytes())
        };
        instruction(LOAD_WORD, 0, 0, 4)?; // seccomp_data.arch
        instruction(JUMP_EQ, 1, 0, abi)?;
        instruction(RETURN, 0, 0, KILL)?;
        instruction(LOAD_WORD, 0, 0, 0)?; // seccomp_data.nr
        if env::consts::ARCH == "x86_64" {
            instruction(JUMP_BITS_SET, 0, 1, 0x40000000)?; // x32 shares the audit arch
            instruction(RETURN, 0, 0, KILL)?;
        }
        // Keyrings are not namespaced. Also block perf/BPF/userfaultfd and io_uring.
        for &number in blocked.iter().chain([425, 426, 427].iter()) {
            instruction(JUMP_EQ, 0, 1, number)?;
            instruction(RETURN, 0, 0, EPERM)?;
        }
        // Some socket families (e.g. VSOCK) can reach outside a network namespace.
        instruction(JUMP_EQ, 0, 5, socket)?;
        instruction(LOAD_WORD, 0, 0, 16)?; // low word of seccomp_data.args[0]
        instruction(JUMP_EQ, 3, 0, 1)?; // AF_UNIX
        instruction(JUMP_EQ, 2, 0, 2)?; // AF_INET
        instruction(JUMP_EQ, 1, 0, 10)?; // AF_INET6
        instruction(RETURN, 0, 0, EPERM)?;
        instruction(RETURN, 0, 0, ALLOW)?;
        filter.rewind()?;
        Ok(filter)
    }

    fn limits(cmd: &mut Command) -> &mut Command {
        cmd.args([
            "--remount-ro",
            "/",
            "--",
            "/usr/bin/prlimit",
            "--core=0",
            "--fsize=67108864",
            "--nofile=256",
            "--nproc=256",
            "--cpu=10",
        ])
    }

    async fn workspace_dir(workspace: &Path) -> Result<File> {
        ensure!(
            !workspace.as_os_str().is_empty(),
            "missing workspace directory"
        );
        fs::create_dir_all(workspace)
            .await
            .context("create sandbox workspace")?;
        Ok(File::from(
            open(
                workspace,
                OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .context("open sandbox workspace directory (not a symlink)")?,
        ))
    }

    async fn read_output(source: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        source
            .take((MAX_OUTPUT + 1) as u64)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(
            bytes.len() <= MAX_OUTPUT,
            "sandbox output exceeds {MAX_OUTPUT} bytes"
        );
        Ok(bytes)
    }

    pub(super) async fn shell(workspace: &Path, writable: bool, command: &str) -> Result<String> {
        ensure!(
            command.len() <= MAX_OUTPUT,
            "sandbox command exceeds {MAX_OUTPUT} bytes"
        );
        let workspace = workspace_dir(workspace).await?;
        let mut cmd = confined()?;
        let mount = if writable {
            "--bind-fd"
        } else {
            "--ro-bind-fd"
        };
        let workspace_fd = inherit(&mut cmd, workspace);
        cmd.arg(mount).arg(workspace_fd).args([
            "/workspace",
            "--chdir",
            "/workspace",
            "--ro-bind-try",
            "/usr/share/git-core",
            "/usr/share/git-core",
        ]);
        let mut child = limits(&mut cmd)
            .args([
                "--as=1073741824",
                "--",
                "/bin/bash",
                "--noprofile",
                "--norc",
                "-c",
            ])
            .arg(format!("exec 2>&1\n{command}"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("start sandbox shell (requires bubblewrap and prlimit)")?;
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let result = timeout(DEADLINE, async {
            tokio::try_join!(read_output(stdout), read_output(stderr), async {
                Ok(child.wait().await?)
            })
        })
        .await
        .context("sandbox shell timed out")
        .and_then(|result| result);
        let (output, diagnostics, status) = match result {
            Ok(output) => output,
            Err(error) => {
                let _ = child.kill().await;
                return Err(error);
            }
        };
        let output = String::from_utf8_lossy(&output);
        ensure!(
            status.success(),
            "sandbox shell exited with {status}: {output}{}",
            String::from_utf8_lossy(&diagnostics)
        );
        Ok(output.into_owned())
    }

    async fn chromium() -> Result<PathBuf> {
        if let Some(configured) = env::var_os("AGENTX_CHROMIUM") {
            let configured = PathBuf::from(configured);
            ensure!(
                configured.is_absolute(),
                "AGENTX_CHROMIUM must be an absolute executable path"
            );
            return fs::canonicalize(&configured)
                .await
                .context("locate AGENTX_CHROMIUM");
        }
        for path in [
            "/usr/lib/chromium/chromium",
            "/opt/google/chrome/chrome",
            "/usr/bin/chromium",
        ] {
            if let Ok(resolved) = fs::canonicalize(path).await {
                return Ok(resolved);
            }
        }
        let cache = env::var_os("PLAYWRIGHT_BROWSERS_PATH")
            .map(PathBuf::from)
            .or_else(|| {
                env::var_os("XDG_CACHE_HOME")
                    .map(PathBuf::from)
                    .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
                    .map(|cache| cache.join("ms-playwright"))
            });
        if let Some(cache) = cache {
            if let Ok(mut installs) = fs::read_dir(cache).await {
                let mut latest: Option<((u32, bool), PathBuf)> = None;
                let arch = match env::consts::ARCH {
                    "aarch64" => "arm64",
                    _ => "x64",
                };
                while let Some(entry) = installs.next_entry().await? {
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else { continue };
                    let (revision, headless, folders, binary) =
                        if let Some(revision) = name.strip_prefix("chromium_headless_shell-") {
                            (
                                revision,
                                true,
                                [
                                    format!("chrome-headless-shell-linux-{arch}"),
                                    "chrome-headless-shell-linux64".into(),
                                ],
                                "chrome-headless-shell",
                            )
                        } else if let Some(revision) = name.strip_prefix("chromium-") {
                            (
                                revision,
                                false,
                                [format!("chrome-linux-{arch}"), "chrome-linux64".into()],
                                "chrome",
                            )
                        } else {
                            continue;
                        };
                    let Ok(revision) = revision.parse::<u32>() else {
                        continue;
                    };
                    let version = (revision, headless);
                    for folder in folders {
                        if latest.as_ref().is_some_and(|(best, _)| *best >= version) {
                            break;
                        }
                        if let Ok(path) =
                            fs::canonicalize(entry.path().join(folder).join(binary)).await
                        {
                            latest = Some((version, path));
                        }
                    }
                }
                if let Some((_, path)) = latest {
                    return Ok(path);
                }
            }
        }
        bail!("Chromium not found; install Chromium or set AGENTX_CHROMIUM to its executable")
    }

    fn browser_command(binary: &Path) -> Result<Command> {
        let directory = binary
            .parent()
            .context("Chromium executable has no parent directory")?;
        let mut cmd = confined()?;
        cmd.args([
            "--ro-bind-try",
            "/usr/share/fonts",
            "/usr/share/fonts",
            "--ro-bind-try",
            "/etc/fonts",
            "/etc/fonts",
        ]);
        let sandbox_binary = if binary.starts_with("/usr/bin") || binary.starts_with("/usr/lib") {
            binary.to_path_buf()
        } else {
            ensure!(
                directory != Path::new("/"),
                "Chromium must be installed in a dedicated directory"
            );
            cmd.arg("--ro-bind").arg(directory).arg("/browser");
            Path::new("/browser").join(binary.file_name().context("invalid Chromium executable")?)
        };
        // Chromium's debugging pipe uses fd 3 and 4, not its standard streams.
        // bwrap supplies nesting, PID/mount/network isolation and privilege dropping.
        limits(&mut cmd)
            .args([
                "--data=1073741824",
                "--",
                "/bin/sh",
                "-c",
                "exec \"$@\" 3<&0 4>&1 0</dev/null 1>&2",
                "chromium",
            ])
            .arg(sandbox_binary)
            .args([
                "--headless",
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-background-networking",
                "--disable-gpu",
                "--disable-extensions",
                "--no-first-run",
                "--no-proxy-server",
                "--renderer-process-limit=2",
                "--remote-debugging-pipe",
                "--user-data-dir=/tmp/chromium",
                "about:blank",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(cmd)
    }

    fn html_url(path: &str) -> Result<Url> {
        let path = Path::new(path);
        ensure!(
            path.extension()
                .and_then(OsStr::to_str)
                .is_some_and(
                    |ext| ext.eq_ignore_ascii_case("html") || ext.eq_ignore_ascii_case("htm")
                ),
            "browser requires a workspace-relative HTML path"
        );
        let mut url = Url::parse(ORIGIN)?;
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| anyhow!("invalid workspace origin"))?;
        segments.clear();
        for component in path.components() {
            match component {
                Component::Normal(name) => {
                    let name = name
                        .to_str()
                        .filter(|name| !name.contains('\0'))
                        .context("invalid browser path segment")?;
                    segments.push(name);
                }
                Component::CurDir => (),
                _ => bail!("browser requires a workspace-relative HTML path"),
            }
        }
        drop(segments);
        Ok(url)
    }

    async fn asset(root: &File, url: &Url, remaining: u64) -> Result<(Vec<u8>, &'static str)> {
        let path = percent_decode_str(url.path().trim_start_matches('/')).decode_utf8()?;
        let path = Path::new(path.as_ref());
        let fd = openat2(
            root,
            path,
            OFlags::PATH | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_MAGICLINKS | ResolveFlags::NO_XDEV,
        )?;
        let file = File::from(fd);
        let metadata = file.metadata()?;
        let max = remaining.min(MAX_ASSET);
        ensure!(
            metadata.is_file() && metadata.len() <= max,
            "workspace asset is not a bounded regular file"
        );
        // Reopen the checked inode, not the mutable pathname. O_PATH avoids activating special files.
        let source = File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        fs::File::from_std(source)
            .take(max + 1)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(
            bytes.len() as u64 <= max,
            "workspace browser asset budget exceeded"
        );
        let mime = match path
            .extension()
            .and_then(OsStr::to_str)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("html" | "htm") => "text/html; charset=utf-8",
            Some("css") => "text/css; charset=utf-8",
            Some("js" | "mjs") => "text/javascript; charset=utf-8",
            Some("json") => "application/json",
            Some("svg") => "image/svg+xml",
            Some("png") => "image/png",
            Some("jpg" | "jpeg") => "image/jpeg",
            Some("gif") => "image/gif",
            Some("webp") => "image/webp",
            Some("woff") => "font/woff",
            Some("woff2") => "font/woff2",
            Some("wasm") => "application/wasm",
            _ => "application/octet-stream",
        };
        Ok((bytes, mime))
    }

    struct Browser {
        input: ChildStdin,
        output: BufReader<ChildStdout>,
        root: File,
        page: Url,
        sequence: u64,
        remaining: u64,
        requests: usize,
        main_frame: String,
        loaded: Option<String>,
    }

    impl Browser {
        async fn send(
            &mut self,
            method: &str,
            params: Value,
            session: Option<&str>,
        ) -> Result<u64> {
            self.sequence += 1;
            let mut message = json!({"id": self.sequence, "method": method, "params": params});
            if let Some(session) = session {
                message["sessionId"] = json!(session);
            }
            let mut bytes = serde_json::to_vec(&message)?;
            bytes.push(0);
            self.input
                .write_all(&bytes)
                .await
                .context("write Chromium protocol message")?;
            Ok(self.sequence)
        }

        async fn receive(&mut self) -> Result<Value> {
            let mut bytes = Vec::new();
            (&mut self.output)
                .take((MAX_OUTPUT * 4) as u64)
                .read_until(0, &mut bytes)
                .await?;
            ensure!(
                bytes.pop() == Some(0),
                "Chromium closed its protocol pipe or exceeded the message limit"
            );
            let message: Value = serde_json::from_slice(&bytes)?;
            let params = &message["params"];
            match message["method"].as_str() {
                Some("Fetch.requestPaused") => {
                    let session = message["sessionId"]
                        .as_str()
                        .context("missing Chromium request session")?;
                    self.serve(params, session).await?;
                }
                Some("Page.lifecycleEvent")
                    if params["name"] == "load" && params["frameId"] == self.main_frame =>
                {
                    self.loaded = params["loaderId"].as_str().map(str::to_owned);
                }
                _ => (),
            }
            Ok(message)
        }

        async fn serve(&mut self, params: &Value, session: &str) -> Result<()> {
            self.requests += 1;
            ensure!(
                self.requests <= 128,
                "workspace browser request limit exceeded"
            );
            let id = params["requestId"]
                .as_str()
                .context("missing Chromium request ID")?;
            let url = params["request"]["url"]
                .as_str()
                .and_then(|url| Url::parse(url).ok());
            let Some(url) = url.filter(|url| url.origin().ascii_serialization() == ORIGIN) else {
                self.send(
                    "Fetch.failRequest",
                    json!({"requestId": id, "errorReason": "BlockedByClient"}),
                    Some(session),
                )
                .await?;
                return Ok(());
            };
            let (status, content, mime) = if params["request"]["method"] == "GET" {
                match asset(&self.root, &url, self.remaining).await {
                    Ok((bytes, mime)) => (200, bytes, mime),
                    Err(error) if url == self.page && params["resourceType"] == "Document" => {
                        return Err(error.context("cannot open workspace HTML page"));
                    }
                    Err(_) => (404, Vec::new(), "text/plain"),
                }
            } else {
                (405, Vec::new(), "text/plain")
            };
            self.remaining -= content.len() as u64;
            self.send(
                "Fetch.fulfillRequest",
                json!({
                    "requestId": id, "responseCode": status, "body": STANDARD.encode(content),
                    "responseHeaders": [
                        {"name": "Content-Type", "value": mime},
                        {"name": "X-Content-Type-Options", "value": "nosniff"},
                    ],
                }),
                Some(session),
            )
            .await?;
            Ok(())
        }

        async fn call(
            &mut self,
            method: &str,
            params: Value,
            session: Option<&str>,
        ) -> Result<Value> {
            let id = self.send(method, params, session).await?;
            loop {
                let message = self.receive().await?;
                if message["id"] != id {
                    continue;
                }
                if let Some(error) = message["error"]["message"].as_str() {
                    bail!("Chromium {method} failed: {error}");
                }
                return Ok(message["result"].clone());
            }
        }

        async fn inspect(&mut self) -> Result<String> {
            let target = self
                .call("Target.createTarget", json!({"url": "about:blank"}), None)
                .await?;
            let attached = self
                .call(
                    "Target.attachToTarget",
                    json!({"targetId": target["targetId"], "flatten": true}),
                    None,
                )
                .await?;
            let session = attached["sessionId"]
                .as_str()
                .context("Chromium did not attach to its page")?;
            self.call("Page.enable", json!({}), Some(session)).await?;
            let frames = self
                .call("Page.getFrameTree", json!({}), Some(session))
                .await?;
            self.main_frame = frames["frameTree"]["frame"]["id"]
                .as_str()
                .context("Chromium did not create a page frame")?
                .to_owned();
            self.call(
                "Page.setLifecycleEventsEnabled",
                json!({"enabled": true}),
                Some(session),
            )
            .await?;
            self.call("Fetch.enable", json!({}), Some(session)).await?;
            let url = self.page.as_str().to_owned();
            let nav = self
                .call("Page.navigate", json!({"url": url}), Some(session))
                .await?;
            if let Some(error) = nav["errorText"].as_str() {
                bail!("Chromium could not open the workspace page: {error}");
            }
            let loader = nav["loaderId"]
                .as_str()
                .context("Chromium did not start a page load")?;
            while self.loaded.as_deref() != Some(loader) {
                self.receive().await?;
            }
            let world = self
                .call(
                    "Page.createIsolatedWorld",
                    json!({"frameId": nav["frameId"], "worldName": "agentx"}),
                    Some(session),
                )
                .await?;
            let result = self.call("Runtime.evaluate", json!({
                "contextId": world["executionContextId"], "returnByValue": true,
                "expression": "[location.origin, document.title.slice(0, 4096), document.body?.innerText.slice(0, 16384) ?? '']",
            }), Some(session)).await?;
            let value = &result["result"]["value"];
            ensure!(
                value[0] == ORIGIN,
                "browser navigated away from the workspace page"
            );
            let title = value[1]
                .as_str()
                .context("Chromium returned no document title")?;
            let body = value[2]
                .as_str()
                .context("Chromium returned no rendered document text")?;
            Ok(format!("Title: {title}\n\n{body}"))
        }
    }

    pub(super) async fn browser(workspace: &Path, path: &str) -> Result<String> {
        let page = html_url(path)?;
        let root = workspace_dir(workspace).await?;
        let binary = chromium().await?;
        let mut child = browser_command(&binary)?
            .spawn()
            .context("start Chromium in sandbox")?;
        let mut browser = Browser {
            input: child.stdin.take().expect("piped stdin"),
            output: BufReader::new(child.stdout.take().expect("piped stdout")),
            root,
            page,
            sequence: 0,
            remaining: MAX_ASSET_BYTES,
            requests: 0,
            main_frame: String::new(),
            loaded: None,
        };
        let mut stderr = child
            .stderr
            .take()
            .expect("piped stderr")
            .take((MAX_OUTPUT + 1) as u64);
        let mut diagnostics = Vec::new();
        let result = timeout(DEADLINE, async {
            tokio::select! {
                result = browser.inspect() => result,
                count = stderr.read_to_end(&mut diagnostics) => {
                    ensure!(count? <= MAX_OUTPUT, "Chromium diagnostics exceed {MAX_OUTPUT} bytes");
                    bail!("sandbox Chromium closed its diagnostic pipe");
                }
            }
        })
        .await
        .context("sandbox browser timed out");
        let _ = child.kill().await;
        result?.with_context(|| {
            format!(
                "sandbox Chromium: {}",
                String::from_utf8_lossy(&diagnostics).trim()
            )
        })
    }
}

fn writable(mode: &str) -> Result<bool> {
    match mode {
        "read_only" => Ok(false),
        "workspace_write" => Ok(true),
        _ => anyhow::bail!("unknown sandbox mode: {mode}"),
    }
}

/// Execute a bounded shell command in a private, persistent thread workspace.
pub async fn shell(workspace: &Path, mode: &str, command: &str) -> Result<String> {
    #[cfg(target_os = "linux")]
    return linux::shell(workspace, writable(mode)?, command).await;
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (workspace, writable(mode)?, command);
        anyhow::bail!("sandbox shell requires Linux bubblewrap")
    }
}

/// Render workspace HTML. The browser never writes to the workspace in either mode.
pub async fn browser(workspace: &Path, mode: &str, path: &str) -> Result<String> {
    writable(mode)?;
    #[cfg(target_os = "linux")]
    return linux::browser(workspace, path).await;
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (workspace, path);
        anyhow::bail!("sandbox browser requires Linux bubblewrap")
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shell_persists_only_writable_workspace_changes() {
        let fixture = tempfile::tempdir().unwrap();
        let first = fixture.path().join("first");
        let other = fixture.path().join("other");
        let host_file = fixture.path().join("host-file");
        std::fs::write(&host_file, "outside").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let command = format!(
            "test ! -e '{}' && test \"$HOME\" = /tmp/home && ! echo 2>/dev/null >/dev/tcp/127.0.0.1/{} && printf first > marker && pwd",
            host_file.display(), listener.local_addr().unwrap().port(),
        );
        assert_eq!(
            shell(&first, "workspace_write", &command).await.unwrap(),
            "/workspace\n"
        );
        assert_eq!(
            shell(&first, "read_only", "cat marker").await.unwrap(),
            "first"
        );
        assert!(shell(&first, "read_only", "echo changed > marker")
            .await
            .is_err());
        assert_eq!(
            std::fs::read_to_string(first.join("marker")).unwrap(),
            "first"
        );
        assert!(shell(&other, "read_only", "test -e marker").await.is_err());
        let error = shell(&first, "workspace_write", "yes").await.unwrap_err();
        assert!(error.to_string().contains("output exceeds"), "{error}");
    }

    #[tokio::test]
    async fn browser_renders_local_scripts_without_access_to_host_or_network() {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let outside = fixture.path().join("outside.js");
        std::fs::write(&outside, "window.hostAccess = true").unwrap();
        std::os::unix::fs::symlink(&outside, workspace.join("outside.js")).unwrap();
        let localhost = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        std::fs::write(
            workspace.join("app.js"),
            "document.querySelector('p').innerText = 'rendered'",
        )
        .unwrap();
        std::fs::write(
            workspace.join("page #1.html"),
            format!(
                r#"<!doctype html><title>Workspace page</title>
            <p>source</p><div hidden>invisible</div><script src="app.js"></script>
            <script src="outside.js"></script><script src="http://{}/host.js"></script>
            <script>if (window.hostAccess) document.title = 'Outside workspace';</script>"#,
                localhost.local_addr().unwrap()
            ),
        )
        .unwrap();
        assert_eq!(
            browser(&workspace, "workspace_write", "page #1.html")
                .await
                .unwrap(),
            "Title: Workspace page\n\nrendered"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), localhost.accept())
                .await
                .is_err()
        );
        assert!(browser(&workspace, "read_only", "../outside.html")
            .await
            .is_err());
    }
}
