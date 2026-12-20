use super::*;

#[cfg(test)]
mod deploy_tests {
    use super::*;

    /// The fence image stays `nft` plus the AppArmor parser on alpine,
    /// byte for byte: the content key (and the tar in the bucket) must be
    /// stable across deployments, and the Podman CI job rebuilds this
    /// exact Dockerfile from the const to fence its test bridges.
    #[test]
    fn fence_dockerfile_is_alpine_plus_nftables() {
        assert_eq!(
            FENCE_DOCKERFILE,
            "FROM alpine:3.20\nRUN apk add --no-cache nftables apparmor\n"
        );
    }

    /// `CELLO_NODE` names the node the Worker runs on, injected by the host
    /// into every isolate's `env` (denoland/celld#219). A deployment binding
    /// of the same name would be shadowed by it, so `read_project` refuses
    /// the name loudly — from `vars`, from `.dev.vars`, and from any other
    /// binding kind — instead of letting the Worker read a missing secret.
    #[test]
    fn node_identity_binding_name_is_reserved() {
        fn project_with_vars(dir: &Path, vars: &str) {
            std::fs::write(
                dir.join("wrangler.json"),
                format!(
                    "{{\"name\": \"nodetest\", \"main\": \"index.js\", \
                      \"compatibility_date\": \"2026-01-01\", \"vars\": {{{vars}}}}}"
                ),
            )
            .unwrap();
            std::fs::write(
                dir.join("index.js"),
                "export default { fetch() { return new Response('ok'); } }",
            )
            .unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        project_with_vars(dir.path(), "\"REGION\": \"us-east-1\"");
        let config = dir.path().join("wrangler.json");
        read_project(&config, dir.path(), &VarOverrides::None, false)
            .expect("an ordinary var must parse");
        project_with_vars(dir.path(), "\"CELLO_NODE\": \"spoofed\"");
        match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a CELLO_NODE var must be refused, not shadowed"),
            Err(error) => assert!(
                format!("{error:?}").contains("reserved for the node's own identity"),
                "the refusal must name the reservation: {error:?}"
            ),
        }
        project_with_vars(dir.path(), "");
        let mut dev_vars = BTreeMap::new();
        dev_vars.insert("CELLO_NODE".to_string(), "spoofed".to_string());
        match read_project(&config, dir.path(), &VarOverrides::DevVars(dev_vars), false) {
            Ok(_) => panic!("a CELLO_NODE .dev.vars entry must be refused too"),
            Err(error) => assert!(
                format!("{error:?}").contains("reserved for the node's own identity"),
                "the refusal must name the reservation: {error:?}"
            ),
        }
    }

    #[test]
    fn artifacts_binding_parses_and_gates_the_deployment_feature() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("wrangler.json");
        std::fs::write(
            &config,
            r#"{
              "name": "artifacts-app",
              "main": "index.js",
              "no_bundle": true,
              "compatibility_date": "2026-01-01",
              "artifacts": [
                { "binding": "ARTIFACTS", "namespace": "default" }
              ]
            }"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        let project = read_project(&config, dir.path(), &VarOverrides::None, false)
            .expect("artifacts config parses");
        assert!(secret_binding(&project, "ARTIFACTS", "artifacts").is_some());
        let built = build(&plain_deploy_options(&config)).expect("artifacts build");
        assert!(built
            .manifest
            .required_features
            .iter()
            .any(|feature| feature == FEATURE_ARTIFACTS_V1));

        std::fs::write(
            &config,
            r#"{
              "name": "artifacts-app",
              "main": "index.js",
              "no_bundle": true,
              "compatibility_date": "2026-01-01",
              "artifacts": [
                { "binding": "ARTIFACTS", "namespace": "default", "remote": true }
              ]
            }"#,
        )
        .unwrap();
        let error = match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("remote Artifacts bindings are refused"),
            Err(error) => error,
        };
        assert!(format!("{error:#}").contains("remote"), "{error:#}");

        std::fs::write(
            &config,
            r#"{
              "name": "artifacts-app",
              "main": "index.js",
              "no_bundle": true,
              "compatibility_date": "2026-01-01",
              "artifacts": [
                { "binding": "ARTIFACTS", "namespace": "bad/namespace" }
              ]
            }"#,
        )
        .unwrap();
        let error = match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("invalid Artifacts namespaces are refused"),
            Err(error) => error,
        };
        assert!(
            format!("{error:#}").contains("invalid Artifacts namespace"),
            "{error:#}"
        );
    }

    #[test]
    fn oidc_bindings_parse_and_gate_deployment_features() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("wrangler.json");
        std::fs::write(
            &config,
            r#"{
              "name": "oidc-app",
              "main": "index.js",
              "no_bundle": true,
              "compatibility_date": "2026-01-01",
              "oidc_tokens": [
                { "binding": "API_TOKEN", "audience": "https://api.example.com" },
                { "binding": "RSA_TOKEN", "audience": "api://AzureADTokenExchange", "alg": "RS256" }
              ],
              "federated_credentials": [
                {
                  "binding": "ORDERS_AWS",
                  "provider": "aws",
                  "role_arn": "arn:aws:iam::123456789012:role/orders-worker",
                  "region": "eu-west-1"
                }
              ]
            }"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        let project = read_project(&config, dir.path(), &VarOverrides::None, false)
            .expect("OIDC config parses");
        assert!(secret_binding(&project, "API_TOKEN", "oidc_tokens").is_some());
        assert!(secret_binding(&project, "RSA_TOKEN", "oidc_tokens").is_some());
        assert_eq!(
            secret_binding(&project, "API_TOKEN", "oidc_tokens")
                .and_then(|binding| binding.get("alg"))
                .and_then(Value::as_str),
            Some("ES256")
        );
        assert!(secret_binding(&project, "ORDERS_AWS", "federated_credentials").is_some());
        let built = build(&plain_deploy_options(&config)).expect("OIDC build");
        assert!(built
            .manifest
            .required_features
            .iter()
            .any(|feature| feature == FEATURE_OIDC_TOKENS_V1));
        assert!(built
            .manifest
            .required_features
            .iter()
            .any(|feature| feature == FEATURE_FEDERATED_CREDENTIALS_V1));

        std::fs::write(
            &config,
            r#"{
              "name": "oidc-app",
              "main": "index.js",
              "no_bundle": true,
              "compatibility_date": "2026-01-01",
              "oidc_tokens": [
                { "binding": "BAD", "audience": "contains whitespace" }
              ]
            }"#,
        )
        .unwrap();
        let error = match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("invalid OIDC audience is refused"),
            Err(error) => error,
        };
        assert!(
            format!("{error:#}").contains("printable ASCII"),
            "{error:#}"
        );
    }

    fn deploy_secrets_project(dir: &Path, extra_config: &str) -> PathBuf {
        std::fs::write(
            dir.join("wrangler.json"),
            format!(
                "{{\"name\": \"secret-app\", \"main\": \"index.js\", \
                  \"compatibility_date\": \"2026-01-01\"{extra_config}}}"
            ),
        )
        .unwrap();
        std::fs::write(
            dir.join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        dir.join("wrangler.json")
    }

    fn secret_binding<'a>(project: &'a Project, name: &str, kind: &str) -> Option<&'a Value> {
        project.metadata["bindings"]
            .as_array()?
            .iter()
            .find(|binding| {
                binding.get("name").and_then(Value::as_str) == Some(name)
                    && binding.get("type").and_then(Value::as_str) == Some(kind)
            })
    }

    fn plain_deploy_options(config: &Path) -> Options {
        let mut options = secret_build_options(config, BTreeMap::new());
        options.vars = VarOverrides::None;
        options
    }

    fn secret_build_options(config: &Path, explicit: BTreeMap<String, String>) -> Options {
        Options {
            config: Some(config.to_path_buf()),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: false,
            json: false,
            vars: VarOverrides::Secrets {
                explicit,
                inherited: BTreeMap::new(),
            },
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        }
    }

    async fn write_secret_build(
        bucket: &Bucket,
        config: &Path,
        explicit: BTreeMap<String, String>,
    ) -> Built {
        let built =
            build(&secret_build_options(config, explicit)).expect("build secret deployment");
        write(bucket, &built)
            .await
            .expect("write secret deployment");
        built
    }

    #[test]
    fn secret_options_parse_commands_flags_and_script_selection() {
        let listed = secret_options_from_arguments(
            ["list", "app", "--bucket", "s3://fleet", "--json"].map(str::to_string),
        )
        .unwrap()
        .unwrap();
        assert_eq!(listed.command, SecretCommand::List);
        assert_eq!(listed.script.as_deref(), Some("app"));
        assert_eq!(listed.bucket.as_deref(), Some("s3://fleet"));
        assert!(listed.json);

        let aliased = secret_options_from_arguments(
            [
                "list",
                "--name",
                "app2",
                "--format",
                "json",
                "--bucket",
                "s3://fleet",
            ]
            .map(str::to_string),
        )
        .unwrap()
        .unwrap();
        assert_eq!(aliased.script.as_deref(), Some("app2"));
        assert!(aliased.json);

        let put = secret_options_from_arguments(
            [
                "put",
                "TOKEN",
                "--config",
                "project/wrangler.json",
                "--bucket",
                "s3://fleet",
                "--endpoint",
                "http://localhost:9000",
                "--region",
                "eu-west-1",
            ]
            .map(str::to_string),
        )
        .unwrap()
        .unwrap();
        assert_eq!(put.command, SecretCommand::Put);
        assert_eq!(put.key.as_deref(), Some("TOKEN"));
        assert_eq!(put.config, Some(PathBuf::from("project/wrangler.json")));
        assert_eq!(put.endpoint.as_deref(), Some("http://localhost:9000"));
        assert_eq!(put.region.as_deref(), Some("eu-west-1"));

        let deleted = secret_options_from_arguments(
            [
                "delete",
                "TOKEN",
                "--script",
                "app",
                "--bucket",
                "s3://fleet",
            ]
            .map(str::to_string),
        )
        .unwrap()
        .unwrap();
        assert_eq!(deleted.command, SecretCommand::Delete);
        assert_eq!(deleted.key.as_deref(), Some("TOKEN"));
        assert_eq!(deleted.script.as_deref(), Some("app"));

        for (arguments, expected) in [
            (vec!["rotate"], "unknown `cello secret` command"),
            (vec!["delete"], "names one KEY"),
            (vec!["put", "A", "B"], "takes one KEY"),
            (vec!["put", "bad-name"], "invalid secret binding name"),
            (
                vec!["delete", "CELLO_NODE"],
                "reserved for the node's own identity",
            ),
            (
                vec!["list", "--format", "yaml"],
                "`--format` must be json or pretty",
            ),
            (
                vec!["list", "--nope"],
                "unknown argument for `cello secret list`",
            ),
            (vec!["list", "app", "other"], "takes one script"),
        ] {
            let error =
                secret_options_from_arguments(arguments.iter().map(|value| value.to_string()))
                    .unwrap_err();
            assert!(
                format!("{error:#}").contains(expected),
                "expected {expected:?} in {error:#}"
            );
        }
        assert!(
            secret_options_from_arguments(Vec::<String>::new())
                .unwrap()
                .is_none(),
            "no subcommand prints secret help"
        );
    }

    #[test]
    fn secret_argument_errors_never_echo_canary_values() {
        const CANARY: &str = "CANARY-ARG-9f3a";
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secrets.json");
        std::fs::write(&file, "{}").unwrap();
        let deploy_error = match options_from_arguments(
            ["app", "--secrets-file", file.to_str().unwrap(), CANARY].map(str::to_string),
        ) {
            Err(error) => error,
            Ok(_) => panic!("the extra positional must be refused"),
        };
        assert!(
            !format!("{deploy_error:#}").contains(CANARY),
            "deploy argument error echoed a canary: {deploy_error:#}"
        );

        let bogus = format!("--bogus={CANARY}");
        let deploy_bogus = match options_from_arguments([
            "app".to_string(),
            "--secrets-file".to_string(),
            file.to_str().unwrap().to_string(),
            bogus.clone(),
        ]) {
            Err(error) => error,
            Ok(_) => panic!("unknown deploy flag must be refused"),
        };
        assert!(
            !format!("{deploy_bogus:#}").contains(CANARY),
            "deploy unknown-flag error echoed a canary: {deploy_bogus:#}"
        );
        let deploy_unknown = match options_from_arguments([
            "app".to_string(),
            "--secrets-file".to_string(),
            file.to_str().unwrap().to_string(),
            "--bogus".to_string(),
            CANARY.to_string(),
        ]) {
            Err(error) => error,
            Ok(_) => panic!("unknown deploy flag must be refused"),
        };
        assert!(
            !format!("{deploy_unknown:#}").contains(CANARY),
            "deploy unknown-flag error echoed a canary: {deploy_unknown:#}"
        );
        let cases: Vec<Vec<&str>> = vec![
            vec!["put", "TOKEN", CANARY],
            vec!["delete", "TOKEN", CANARY],
            vec!["list", "app", CANARY],
            vec!["put", "TOKEN", "--format", CANARY],
            vec!["put", "TOKEN", "--bogus", CANARY],
            vec!["put", "TOKEN", bogus.as_str()],
            vec!["put", CANARY],
            vec!["list", CANARY],
            vec!["list", "--script", CANARY],
            vec![CANARY],
        ];
        for arguments in cases {
            let owned: Vec<String> = arguments.iter().map(|value| value.to_string()).collect();
            let error = secret_options_from_arguments(owned).unwrap_err();
            let message = format!("{error:#}");
            assert!(
                !message.contains(CANARY),
                "secret argument error echoed a canary: {message}"
            );
        }
    }

    #[test]
    fn proto_vars_are_omitted_and_explicit_secrets_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let marker = "proto-marker-value";
        let config = deploy_secrets_project(
            dir.path(),
            &format!(r#", "vars": {{"__proto__": "{marker}", "KEEP": "kept"}}"#),
        );
        let project = read_project(&config, dir.path(), &VarOverrides::None, false)
            .expect("wrangler accepts vars.__proto__");
        assert!(
            secret_binding(&project, "__proto__", "plain_text").is_none(),
            "vars.__proto__ must be omitted from the bindings"
        );
        assert!(
            secret_binding(&project, "KEEP", "plain_text").is_some(),
            "the other vars must remain"
        );
        assert!(
            !serde_json::to_string(&project.metadata)
                .unwrap()
                .contains(marker),
            "an omitted var value must not enter the manifest"
        );

        let config = deploy_secrets_project(dir.path(), "");
        let mut dev_vars = BTreeMap::new();
        dev_vars.insert("__proto__".to_string(), marker.to_string());
        let project = read_project(&config, dir.path(), &VarOverrides::DevVars(dev_vars), false)
            .expect("dev vars __proto__ is omitted like a config var");
        assert!(
            secret_binding(&project, "__proto__", "plain_text").is_none(),
            "dev vars __proto__ must be omitted from the bindings"
        );
        assert!(
            !serde_json::to_string(&project.metadata)
                .unwrap()
                .contains(marker),
            "an omitted dev var value must not enter the manifest"
        );

        let mut explicit = BTreeMap::new();
        explicit.insert("__proto__".to_string(), marker.to_string());
        let error = match read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit,
                inherited: BTreeMap::new(),
            },
            false,
        ) {
            Err(error) => error,
            Ok(_) => panic!("__proto__ must be refused as an explicit secret"),
        };
        let message = format!("{error:#}");
        assert!(
            message.contains("invalid secret binding name"),
            "unexpected secret error: {message}"
        );
        assert!(
            !message.contains(marker),
            "secret error echoed a value: {message}"
        );

        let error = secret_options_from_arguments(
            ["put", "__proto__", "--bucket", "s3://fleet"].map(str::to_string),
        )
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains("invalid secret binding name") && !message.contains("__proto__"),
            "secret command error must refuse the name without echoing it: {message}"
        );
    }

    #[test]
    fn deploy_options_parse_secrets_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secrets.json");
        std::fs::write(&file, r#"{"TOKEN":"s3cr3t"}"#).unwrap();
        let options = options_from_arguments(
            ["app", "--dry-run", "--secrets-file", file.to_str().unwrap()].map(str::to_string),
        )
        .unwrap()
        .unwrap();
        assert!(options.dry_run);
        assert_eq!(options.config, Some(PathBuf::from("app")));
        match options.vars {
            VarOverrides::Secrets {
                explicit,
                inherited,
            } => {
                assert_eq!(explicit.get("TOKEN").map(String::as_str), Some("s3cr3t"));
                assert!(inherited.is_empty());
            }
            _ => panic!("--secrets-file must produce Secrets overrides"),
        }
        let error = match options_from_arguments(["app", "--secrets-file"].map(str::to_string)) {
            Err(error) => error,
            Ok(_) => panic!("a missing path is refused"),
        };
        assert!(
            format!("{error:#}").contains("--secrets-file requires a value"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn secrets_dotenv_matches_wrangler_dotenv_and_expand_probe() {
        struct Case {
            name: String,
            input: String,
            env: BTreeMap<String, String>,
            expected: BTreeMap<String, String>,
        }
        let raw: Vec<Value> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/secrets-dotenv-probe.json"
        )))
        .expect("dotenv probe fixture");
        let cases: Vec<Case> = raw
            .into_iter()
            .map(|mut case| {
                let object = case.as_object_mut().expect("case object");
                Case {
                    name: object
                        .remove("name")
                        .and_then(|value| value.as_str().map(str::to_string))
                        .expect("case name"),
                    input: object
                        .remove("input")
                        .and_then(|value| value.as_str().map(str::to_string))
                        .expect("case input"),
                    env: serde_json::from_value(object.remove("env").expect("case env"))
                        .expect("case env map"),
                    expected: serde_json::from_value(
                        object.remove("expected").expect("case expected"),
                    )
                    .expect("case expected map"),
                }
            })
            .collect();
        for case in cases {
            let actual = crate::env_vars::parse_secrets_dotenv(&case.input, &case.env);
            assert_eq!(actual, case.expected, "case {}", case.name);
        }
    }

    #[test]
    fn secrets_file_reads_json_and_dotenv() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("secrets.json");
        std::fs::write(&json, r#"{"TOKEN":"s3cr3t","EMPTY":"","QUOTED":"a=b"}"#).unwrap();
        assert_eq!(
            parse_secrets_file(&json).unwrap(),
            BTreeMap::from([
                ("TOKEN".to_string(), "s3cr3t".to_string()),
                ("EMPTY".to_string(), String::new()),
                ("QUOTED".to_string(), "a=b".to_string()),
            ])
        );
        let dotenv = dir.path().join("secrets.env");
        std::fs::write(
            &dotenv,
            "# comment\nexport TOKEN=\"s3cr3t\"\nOTHER='p@ss'\nPEM=\"line1\nline2\"\n",
        )
        .unwrap();
        assert_eq!(
            parse_secrets_file(&dotenv).unwrap(),
            BTreeMap::from([
                ("TOKEN".to_string(), "s3cr3t".to_string()),
                ("OTHER".to_string(), "p@ss".to_string()),
                ("PEM".to_string(), "line1\nline2".to_string()),
            ])
        );
        let plain = dir.path().join("plain.env");
        std::fs::write(&plain, "TOKEN=s3cr3t\n").unwrap();
        assert_eq!(
            parse_secrets_file(&plain).unwrap(),
            BTreeMap::from([("TOKEN".to_string(), "s3cr3t".to_string())])
        );
        let empty_json = dir.path().join("empty.json");
        std::fs::write(&empty_json, "{}").unwrap();
        assert!(parse_secrets_file(&empty_json).unwrap().is_empty());
    }

    #[test]
    fn secrets_file_drops_json_null_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mixed = dir.path().join("mixed-null.json");
        std::fs::write(
            &mixed,
            r#"{"TOKEN": null, "KEEP": "kept-value", "ALSO_NULL": null}"#,
        )
        .unwrap();
        assert_eq!(
            parse_secrets_file(&mixed).unwrap(),
            BTreeMap::from([("KEEP".to_string(), "kept-value".to_string())]),
            "Wrangler drops JSON null entries instead of rejecting them"
        );
        let only_null = dir.path().join("only-null.json");
        std::fs::write(&only_null, r#"{"TOKEN": null}"#).unwrap();
        assert!(
            parse_secrets_file(&only_null).unwrap().is_empty(),
            "a file whose only entry is null drops to no secrets"
        );
    }

    #[test]
    fn secrets_file_rejects_bad_input_without_echoing_values() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        let error = format!("{:#}", parse_secrets_file(&missing).unwrap_err());
        assert!(
            error.contains("read secrets file") && error.contains("missing.json"),
            "missing file must name the path: {error}"
        );

        let cases = [
            (
                "bad.json",
                r#"{"TOKEN": "do-not-echo"#,
                "parse secrets file",
            ),
            ("array.json", r#"["do-not-echo"]"#, "must be a JSON object"),
        ];
        for (name, contents, expected) in cases {
            let file = dir.path().join(name);
            std::fs::write(&file, contents).unwrap();
            let error = format!("{:#}", parse_secrets_file(&file).unwrap_err());
            assert!(
                error.contains(expected),
                "{name}: unexpected error: {error}"
            );
            assert!(
                !error.contains("do-not-echo"),
                "{name}: error echoed a value: {error}"
            );
        }

        let number = dir.path().join("number.json");
        std::fs::write(&number, r#"{"TOKEN": 987654321}"#).unwrap();
        let error = format!("{:#}", parse_secrets_file(&number).unwrap_err());
        assert!(
            error.contains("value for \"TOKEN\"") && error.contains("must be a string"),
            "unexpected error: {error}"
        );
        assert!(
            !error.contains("987654321"),
            "error echoed a value: {error}"
        );

        // dotenv itself skips lines that do not match its grammar, so a
        // file with no parseable entry is the malformed case. A partially
        // broken file is covered by the probe fixture (`ignored-garbage`).
        let malformed = dir.path().join("malformed.env");
        std::fs::write(&malformed, "BROKEN-LINE\n").unwrap();
        let error = format!("{:#}", parse_secrets_file(&malformed).unwrap_err());
        assert!(error.contains("is not valid"), "unexpected error: {error}");

        let comments = dir.path().join("comments.env");
        std::fs::write(&comments, "# only a comment\n").unwrap();
        let error = format!("{:#}", parse_secrets_file(&comments).unwrap_err());
        assert!(error.contains("is not valid"), "unexpected error: {error}");
    }

    #[test]
    fn secret_bindings_override_config_vars_and_inherit_unmentioned() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(
            dir.path(),
            r#", "vars": {"PLAIN": "from-config", "OVERRIDE": "from-config", "CONFIG_WINS": "from-config"},
               "kv_namespaces": [{"binding": "KV", "id": "kv-id"}]"#,
        );
        let project = read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit: BTreeMap::from([
                    ("OVERRIDE".to_string(), "secret-value".to_string()),
                    ("NEW_SECRET".to_string(), "new-value".to_string()),
                ]),
                inherited: BTreeMap::from([
                    ("OLD_SECRET".to_string(), "old-value".to_string()),
                    ("CONFIG_WINS".to_string(), "inherited".to_string()),
                    ("KV".to_string(), "inherited".to_string()),
                ]),
            },
            false,
        )
        .expect("secrets must deploy");
        assert_eq!(
            secret_binding(&project, "OVERRIDE", "secret_text")
                .and_then(|binding| binding.get("text"))
                .and_then(Value::as_str),
            Some("secret-value"),
            "an explicit secret overrides a config var"
        );
        assert!(
            secret_binding(&project, "OVERRIDE", "plain_text").is_none(),
            "the overridden var must not remain beside the secret"
        );
        assert_eq!(
            secret_binding(&project, "PLAIN", "plain_text")
                .and_then(|binding| binding.get("text"))
                .and_then(Value::as_str),
            Some("from-config")
        );
        assert_eq!(
            secret_binding(&project, "NEW_SECRET", "secret_text")
                .and_then(|binding| binding.get("text"))
                .and_then(Value::as_str),
            Some("new-value")
        );
        assert_eq!(
            secret_binding(&project, "OLD_SECRET", "secret_text")
                .and_then(|binding| binding.get("text"))
                .and_then(Value::as_str),
            Some("old-value"),
            "an unmentioned secret is inherited"
        );
        assert_eq!(
            secret_binding(&project, "CONFIG_WINS", "plain_text")
                .and_then(|binding| binding.get("text"))
                .and_then(Value::as_str),
            Some("from-config"),
            "a binding the config now declares owns its name"
        );
        assert!(
            secret_binding(&project, "CONFIG_WINS", "secret_text").is_none(),
            "the inherited secret must yield to the config var"
        );
        assert!(secret_binding(&project, "KV", "kv").is_some());
        assert!(
            secret_binding(&project, "KV", "secret_text").is_none(),
            "the inherited secret must yield to the KV binding"
        );
    }

    #[test]
    fn secret_names_and_collisions_are_refused_without_values() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(
            dir.path(),
            r#", "kv_namespaces": [{"binding": "KV", "id": "kv-id"}]"#,
        );
        let error = match read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit: BTreeMap::from([("bad-name".to_string(), "marker-value".to_string())]),
                inherited: BTreeMap::new(),
            },
            false,
        ) {
            Err(error) => error,
            Ok(_) => panic!("an invalid secret name is refused"),
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("invalid secret binding name") && message.contains("bad-name"),
            "unexpected error: {message}"
        );
        assert!(!message.contains("marker-value"));

        let error = match read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit: BTreeMap::from([("CELLO_NODE".to_string(), "marker-value".to_string())]),
                inherited: BTreeMap::new(),
            },
            false,
        ) {
            Err(error) => error,
            Ok(_) => panic!("CELLO_NODE is reserved"),
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("reserved for the node's own identity"),
            "unexpected error: {message}"
        );
        assert!(!message.contains("marker-value"));

        let error = match read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit: BTreeMap::from([("KV".to_string(), "marker-value".to_string())]),
                inherited: BTreeMap::new(),
            },
            false,
        ) {
            Err(error) => error,
            Ok(_) => panic!("a secret colliding with a non-var binding is refused"),
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("binding name \"KV\" is declared by both")
                && message.contains("secret_text"),
            "unexpected error: {message}"
        );
        assert!(!message.contains("marker-value"));
    }

    #[test]
    fn asset_only_project_ignores_secrets_like_vars() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("public")).unwrap();
        std::fs::write(dir.path().join("public/index.html"), "<h1>hi</h1>").unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"static-secrets\", \"compatibility_date\": \"2026-01-01\", \
              \"assets\": {\"directory\": \"public\"}}",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        let project = read_project(
            &config,
            dir.path(),
            &VarOverrides::Secrets {
                explicit: BTreeMap::from([("TOKEN".to_string(), "marker-value".to_string())]),
                inherited: BTreeMap::new(),
            },
            false,
        )
        .expect("secrets on an asset-only project are ignored, as vars are");
        let bindings = project.metadata["bindings"]
            .as_array()
            .expect("bindings metadata");
        assert!(
            bindings.iter().all(|binding| {
                binding.get("type").and_then(Value::as_str) != Some("secret_text")
            }),
            "no secret may reach an asset-only deployment: {bindings:?}"
        );
    }

    #[test]
    fn secret_deployment_requires_feature_and_redacts_debug() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let built = build(&Options {
            config: Some(config),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: true,
            json: false,
            vars: VarOverrides::Secrets {
                explicit: BTreeMap::from([(
                    "TOKEN".to_string(),
                    "do-not-print-this-value".to_string(),
                )]),
                inherited: BTreeMap::new(),
            },
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        })
        .expect("secret deployment builds");
        assert!(built
            .manifest
            .required_features
            .iter()
            .any(|feature| feature == FEATURE_SECRET_TEXT_V1));
        let debug = format!("{:?}", built.manifest);
        assert!(
            !debug.contains("do-not-print-this-value"),
            "Manifest Debug leaked a secret: {debug}"
        );
        assert!(debug.contains("********"), "secret was not masked: {debug}");
    }

    #[tokio::test]
    async fn secret_put_list_and_delete_mutate_the_active_deployment() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(
            dir.path(),
            r#", "no_bundle": true, "vars": {"PLAIN": "plain-value"},
               "kv_namespaces": [{"binding": "KV", "id": "kv-id"}]"#,
        );
        let bucket = Bucket::for_test();
        let first = write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([
                ("TOKEN".to_string(), "old-secret-value".to_string()),
                ("KEEP".to_string(), "keep-secret-value".to_string()),
            ]),
        )
        .await;

        let names = list_secrets(&bucket, "secret-app").await.unwrap();
        assert_eq!(names, vec!["KEEP".to_string(), "TOKEN".to_string()]);
        assert!(
            !format!("{names:?}").contains("old-secret-value")
                && !format!("{names:?}").contains("keep-secret-value"),
            "list must carry names only: {names:?}"
        );

        let error = delete_secret(&bucket, "secret-app", "NOPE")
            .await
            .expect_err("deleting an unknown secret must fail");
        assert!(
            format!("{error:#}").contains("no secret named \"NOPE\""),
            "unexpected error: {error:#}"
        );

        let changed = put_secret(&bucket, "secret-app", "TOKEN", "new-secret-value")
            .await
            .unwrap();
        assert_eq!(changed.action, SecretAction::Put);
        assert_ne!(changed.version, first.version);
        assert_eq!(
            inherited_secrets(&bucket, "secret-app").await.unwrap(),
            BTreeMap::from([
                ("KEEP".to_string(), "keep-secret-value".to_string()),
                ("TOKEN".to_string(), "new-secret-value".to_string()),
            ]),
            "put updates the active deployment's secret"
        );

        // A secret put replaces a plain_text config var of the same name, as
        // deploy-time secrets do; a non-var binding of the same name refuses.
        put_secret(&bucket, "secret-app", "PLAIN", "secret-plain-value")
            .await
            .unwrap();
        let active = active_deployment(&bucket, "secret-app")
            .await
            .unwrap()
            .unwrap();
        let bindings = active.manifest.raw_metadata["bindings"].as_array().unwrap();
        assert!(
            bindings.iter().any(|binding| {
                binding.get("name").and_then(Value::as_str) == Some("PLAIN")
                    && binding.get("type").and_then(Value::as_str) == Some("secret_text")
            }),
            "the put secret replaced the plain var: {bindings:?}"
        );
        assert!(
            bindings.iter().all(|binding| {
                !(binding.get("name").and_then(Value::as_str) == Some("PLAIN")
                    && binding.get("type").and_then(Value::as_str) == Some("plain_text"))
            }),
            "the replaced plain var must not remain beside the secret"
        );
        for (name, expected) in [
            ("KV", "already a kv binding"),
            ("bad-name", "invalid secret binding name"),
            ("CELLO_NODE", "reserved for the node's own identity"),
        ] {
            let error = put_secret(&bucket, "secret-app", name, "marker-value")
                .await
                .expect_err("an invalid or colliding secret put must fail");
            let message = format!("{error:#}");
            assert!(
                message.contains(expected),
                "{name}: expected {expected:?} in {message}"
            );
            assert!(
                !message.contains("marker-value"),
                "{name}: leaked a value: {message}"
            );
        }

        let deleted = delete_secret(&bucket, "secret-app", "TOKEN").await.unwrap();
        assert_eq!(deleted.action, SecretAction::Delete);
        assert_eq!(
            list_secrets(&bucket, "secret-app").await.unwrap(),
            vec!["KEEP".to_string(), "PLAIN".to_string()],
            "delete removes the name from the active deployment"
        );
        let inherited = inherited_secrets(&bucket, "secret-app").await.unwrap();
        assert!(
            !inherited.contains_key("TOKEN"),
            "a deleted secret must not be inherited by the next deploy"
        );
        assert_eq!(
            inherited.get("KEEP").map(String::as_str),
            Some("keep-secret-value")
        );

        let error = delete_secret(&bucket, "secret-app", "TOKEN")
            .await
            .expect_err("deleting twice must fail");
        assert!(
            format!("{error:#}").contains("no secret named \"TOKEN\""),
            "unexpected error: {error:#}"
        );

        delete_secret(&bucket, "secret-app", "KEEP").await.unwrap();
        delete_secret(&bucket, "secret-app", "PLAIN").await.unwrap();
        assert!(list_secrets(&bucket, "secret-app")
            .await
            .unwrap()
            .is_empty());
        let active = active_deployment(&bucket, "secret-app")
            .await
            .unwrap()
            .unwrap();
        assert!(
            !active
                .manifest
                .required_features
                .iter()
                .any(|feature| feature == FEATURE_SECRET_TEXT_V1),
            "removing the last secret drops the secret-text feature gate"
        );
    }

    #[tokio::test]
    async fn concurrent_secret_puts_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let bucket = Bucket::for_test();
        write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([("TOKEN".to_string(), "old-secret".to_string())]),
        )
        .await;

        let first = prepare_secret_mutation(
            &bucket,
            "secret-app",
            "KEY_A",
            SecretAction::Put,
            |manifest| set_secret_binding(manifest, "KEY_A", "value-a"),
        )
        .await
        .unwrap();
        let second = prepare_secret_mutation(
            &bucket,
            "secret-app",
            "KEY_B",
            SecretAction::Put,
            |manifest| set_secret_binding(manifest, "KEY_B", "value-b"),
        )
        .await
        .unwrap();
        assert_eq!(first.baseline, second.baseline);
        assert!(matches!(first.baseline, PointerBaseline::Present { .. }));

        let winner = commit_secret_mutation(&bucket, first)
            .await
            .expect("first prepared mutation commits");
        assert_eq!(winner.name, "KEY_A");
        let error = commit_secret_mutation(&bucket, second)
            .await
            .expect_err("the stale concurrent mutation must lose");
        let message = format!("{error:#}");
        assert!(
            message.contains("lost a race") && message.contains("re-run `cello secret put`"),
            "unexpected race error: {message}"
        );
        let secrets = inherited_secrets(&bucket, "secret-app").await.unwrap();
        assert_eq!(secrets.get("KEY_A").map(String::as_str), Some("value-a"));
        assert!(
            !secrets.contains_key("KEY_B"),
            "the loser must not overwrite the winner: {secrets:?}"
        );
        assert_eq!(secrets.get("TOKEN").map(String::as_str), Some("old-secret"));
    }

    #[tokio::test]
    async fn stale_deploy_snapshot_cannot_drop_a_put_secret() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let bucket = Bucket::for_test();
        write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([("TOKEN".to_string(), "old-secret".to_string())]),
        )
        .await;

        let mut options = plain_deploy_options(&config);
        let deploy_baseline = prepare_deploy_overrides(&bucket, &mut options)
            .await
            .unwrap();
        let deployed = build(&options).unwrap();
        assert_eq!(
            secret_text_bindings(&deployed.manifest)
                .get("TOKEN")
                .map(String::as_str),
            Some("old-secret")
        );
        let put = prepare_secret_mutation(
            &bucket,
            "secret-app",
            "KEY_B",
            SecretAction::Put,
            |manifest| set_secret_binding(manifest, "KEY_B", "value-b"),
        )
        .await
        .unwrap();
        assert_eq!(put.baseline, deploy_baseline);

        commit_secret_mutation(&bucket, put).await.unwrap();
        let error = write_with_baseline(&bucket, &deployed, &deploy_baseline)
            .await
            .expect_err("a deploy based on the stale snapshot must lose the race");
        let message = format!("{error:#}");
        assert!(
            message.contains("lost a race") && message.contains("re-run `cello deploy`"),
            "unexpected race error: {message}"
        );
        let secrets = inherited_secrets(&bucket, "secret-app").await.unwrap();
        assert_eq!(secrets.get("KEY_B").map(String::as_str), Some("value-b"));
        assert_eq!(secrets.get("TOKEN").map(String::as_str), Some("old-secret"));
    }

    #[tokio::test]
    async fn concurrent_deploys_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let bucket = Bucket::for_test_content_etags();
        let initial = write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([("TOKEN".to_string(), "old-secret".to_string())]),
        )
        .await;

        let mut options_one = plain_deploy_options(&config);
        options_one.vars = VarOverrides::Secrets {
            explicit: BTreeMap::from([("ONE".to_string(), "one-value".to_string())]),
            inherited: BTreeMap::new(),
        };
        let baseline_one = prepare_deploy_overrides(&bucket, &mut options_one)
            .await
            .unwrap();
        let built_one = build(&options_one).unwrap();
        let mut options_two = plain_deploy_options(&config);
        options_two.vars = VarOverrides::Secrets {
            explicit: BTreeMap::from([("TWO".to_string(), "two-value".to_string())]),
            inherited: BTreeMap::new(),
        };
        let baseline_two = prepare_deploy_overrides(&bucket, &mut options_two)
            .await
            .unwrap();
        let built_two = build(&options_two).unwrap();
        assert_eq!(baseline_one, baseline_two);
        assert_ne!(built_one.version, initial.version);
        assert_ne!(built_two.version, built_one.version);

        write_with_baseline(&bucket, &built_one, &baseline_one)
            .await
            .expect("first deploy commits");
        let error = write_with_baseline(&bucket, &built_two, &baseline_two)
            .await
            .expect_err("the second deploy based on the same snapshot must lose");
        let message = format!("{error:#}");
        assert!(
            message.contains("lost a race") && message.contains("re-run `cello deploy`"),
            "unexpected race error: {message}"
        );
        let secrets = inherited_secrets(&bucket, "secret-app").await.unwrap();
        assert_eq!(secrets.get("TOKEN").map(String::as_str), Some("old-secret"));
        assert_eq!(secrets.get("ONE").map(String::as_str), Some("one-value"));
        assert!(
            !secrets.contains_key("TWO"),
            "the losing deploy must not be applied: {secrets:?}"
        );
    }

    #[tokio::test]
    async fn identical_pointer_writes_invalidate_content_etag_baselines() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let bucket = Bucket::for_test_content_etags();
        let built = write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([("TOKEN".to_string(), "old-secret".to_string())]),
        )
        .await;
        // Confirm the store really is content-addressed: rewriting identical
        // pointer bytes keeps the same ETag, unlike InMemory's version tokens.
        let (pointer_body, before) = bucket
            .get(crate::fleet::CURRENT_POINTER_KEY)
            .await
            .unwrap()
            .unwrap();
        bucket
            .put(crate::fleet::CURRENT_POINTER_KEY, pointer_body.clone())
            .await
            .unwrap();
        let (_, after) = bucket
            .get(crate::fleet::CURRENT_POINTER_KEY)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before, after, "identical bytes must keep one content ETag");

        let mut options = plain_deploy_options(&config);
        let baseline = prepare_deploy_overrides(&bucket, &mut options)
            .await
            .unwrap();
        let rebuilt = build(&options).unwrap();
        assert_eq!(rebuilt.version, built.version);
        write_with_baseline(&bucket, &rebuilt, &baseline)
            .await
            .expect("identical rebuild commits with a fresh pointer revision");
        let error = write_with_baseline(&bucket, &rebuilt, &baseline)
            .await
            .expect_err("a second writer on the old content ETag must lose");
        assert!(
            format!("{error:#}").contains("lost a race"),
            "unexpected race error: {error:#}"
        );
    }

    #[tokio::test]
    async fn inheritance_and_build_share_one_config_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), r#", "no_bundle": true"#);
        let bucket = Bucket::for_test();
        write_secret_build(
            &bucket,
            &config,
            BTreeMap::from([("TOKEN".to_string(), "old-secret".to_string())]),
        )
        .await;

        let snapshot = snapshot_config(Some(config.clone())).unwrap();
        let mut options = plain_deploy_options(&config);
        let baseline = prepare_deploy_overrides_from_snapshot(&bucket, &mut options, &snapshot)
            .await
            .unwrap();
        let source = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, source.replace("\"secret-app\"", "\"other-app\"")).unwrap();
        assert_eq!(
            project_script_name(Some(config.clone())).unwrap(),
            "other-app"
        );
        let built = build_from_snapshot(&options, &snapshot).unwrap();
        assert_eq!(built.script_name, "secret-app");
        assert_eq!(
            secret_text_bindings(&built.manifest)
                .get("TOKEN")
                .map(String::as_str),
            Some("old-secret")
        );
        write_with_baseline(&bucket, &built, &baseline)
            .await
            .unwrap();
        assert!(
            active_deployment_snapshot(&bucket, "other-app")
                .await
                .unwrap()
                .0
                .is_none(),
            "the other script must not receive the inherited secret"
        );
        assert_eq!(
            inherited_secrets(&bucket, "secret-app")
                .await
                .unwrap()
                .get("TOKEN")
                .map(String::as_str),
            Some("old-secret")
        );
    }

    #[tokio::test]
    async fn version_identity_covers_crons_and_manifests_are_immutable() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(
            dir.path(),
            r#", "no_bundle": true, "triggers": {"crons": ["0 * * * *"]}"#,
        );
        let bucket = Bucket::for_test();
        let built_a = build(&plain_deploy_options(&config)).unwrap();
        write(&bucket, &built_a).await.unwrap();

        let source = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, source.replace("0 * * * *", "30 2 * * *")).unwrap();
        let mut options_b = secret_build_options(
            &config,
            BTreeMap::from([("TOKEN".to_string(), "value".to_string())]),
        );
        let baseline_b = prepare_deploy_overrides(&bucket, &mut options_b)
            .await
            .unwrap();
        let built_b = build(&options_b).unwrap();
        assert_ne!(built_b.version, built_a.version);
        write_with_baseline(&bucket, &built_b, &baseline_b)
            .await
            .unwrap();
        let deleted = delete_secret(&bucket, "secret-app", "TOKEN").await.unwrap();
        assert_ne!(
            deleted.version, built_a.version,
            "deleting the secret must not reuse the schedule-A version"
        );
        let stored_a: Manifest = serde_json::from_slice(
            &bucket
                .get(&format!("{}/manifest.json", built_a.prefix))
                .await
                .unwrap()
                .unwrap()
                .0,
        )
        .unwrap();
        assert_eq!(stored_a.crons, vec!["0 * * * *".to_string()]);

        let mut forged_manifest = built_a.manifest.clone();
        forged_manifest.crons = vec!["15 3 * * *".to_string()];
        let forged = Built {
            script_name: built_a.script_name.clone(),
            version: built_a.version.clone(),
            prefix: built_a.prefix.clone(),
            manifest: forged_manifest,
            modules: built_a.modules.clone(),
            assets: None,
            bundled_in: Duration::ZERO,
            images: Vec::new(),
            fence_image: built_a.fence_image.clone(),
            upload_images: false,
            sourcemap: None,
        };
        let error = write_staged(&bucket, &forged)
            .await
            .expect_err("a different manifest at an existing version must be refused");
        assert!(
            format!("{error:#}").contains("already exists with a different manifest"),
            "unexpected immutable-manifest error: {error:#}"
        );
        let stored_after: Manifest = serde_json::from_slice(
            &bucket
                .get(&format!("{}/manifest.json", built_a.prefix))
                .await
                .unwrap()
                .unwrap()
                .0,
        )
        .unwrap();
        assert_eq!(stored_after.crons, vec!["0 * * * *".to_string()]);
    }

    #[tokio::test]
    async fn secret_mutations_refuse_missing_and_asset_only_deployments() {
        let bucket = Bucket::for_test();
        for error in [
            list_secrets(&bucket, "app").await.unwrap_err(),
            delete_secret(&bucket, "app", "TOKEN").await.unwrap_err(),
            put_secret(&bucket, "app", "TOKEN", "marker-value")
                .await
                .unwrap_err(),
        ] {
            let message = format!("{error:#}");
            assert!(
                message.contains("has no active deployment"),
                "unexpected error: {message}"
            );
            assert!(
                !message.contains("marker-value"),
                "error leaked a value: {message}"
            );
        }

        // An asset-only active deployment lists no names and refuses
        // mutations with the reason named, instead of staging a Worker
        // version that cannot be served.
        let manifest = Manifest {
            schema_version: 2,
            version: "aaaaaaaaaaaaaaaa".to_string(),
            script_name: "app".to_string(),
            main_module: None,
            do_classes: Vec::new(),
            sqlite_classes: Vec::new(),
            modules: Vec::new(),
            assets: Some(AssetManifestRef {
                index: "assets.json".to_string(),
                sha256: "0".repeat(64),
                file_count: 0,
                total_bytes: 0,
            }),
            crons: Vec::new(),
            queue_consumers: Vec::new(),
            containers: Vec::new(),
            fence_image: None,
            required_features: Vec::new(),
            raw_metadata: json!({ "bindings": [] }),
        };
        bucket
            .put(
                "deploy/app/aaaaaaaaaaaaaaaa/manifest.json",
                serde_json::to_vec(&manifest).unwrap(),
            )
            .await
            .unwrap();
        let pointer = deployment_pointer("app", "aaaaaaaaaaaaaaaa", None);
        put_pointer(&bucket, crate::fleet::CURRENT_POINTER_KEY, &pointer).await;
        assert!(
            list_secrets(&bucket, "app").await.unwrap().is_empty(),
            "an asset-only deployment has no secret names to list"
        );
        for error in [
            delete_secret(&bucket, "app", "TOKEN").await.unwrap_err(),
            put_secret(&bucket, "app", "TOKEN", "marker-value")
                .await
                .unwrap_err(),
        ] {
            let message = format!("{error:#}");
            assert!(
                message.contains("asset-only"),
                "unexpected error: {message}"
            );
            assert!(
                !message.contains("marker-value"),
                "error leaked a value: {message}"
            );
        }
    }

    /// A `CELLO_NODE` entry in `.env`/`.env.local` is skipped with a warning,
    /// not refused: dotenv files serve other tools too, and the `DotEnv`
    /// contract is "skipped", while the host value wins at runtime regardless
    /// (denoland/celld#219). Explicit `vars` and `.dev.vars` keep the hard
    /// refusal above.
    #[test]
    fn node_identity_dotenv_entry_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"nodetest\", \"main\": \"index.js\", \
              \"compatibility_date\": \"2026-01-01\"}",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        let mut entries = BTreeMap::new();
        entries.insert("CELLO_NODE".to_string(), "spoofed".to_string());
        entries.insert("REGION".to_string(), "us-east-1".to_string());
        let project = read_project(&config, dir.path(), &VarOverrides::DotEnv(entries), false)
            .expect("a dotenv CELLO_NODE entry must be skipped, not refused");
        let names: Vec<&str> = project.metadata["bindings"]
            .as_array()
            .expect("bindings metadata")
            .iter()
            .filter_map(|binding| binding.get("name").and_then(Value::as_str))
            .collect();
        assert!(
            !names.contains(&"CELLO_NODE"),
            "the dotenv identity must not become a binding: {names:?}"
        );
        assert!(
            names.contains(&"REGION"),
            "an ordinary dotenv entry still lands: {names:?}"
        );
    }

    /// A config without `name` serves locally under a stable default but
    /// never deploys: `cello dev` allows the missing name, every other
    /// path still requires it, and a present-but-malformed name is
    /// refused either way — the fallback never launders one.
    #[test]
    fn nameless_project_serves_locally_but_never_deploys() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"main\": \"index.js\", \"compatibility_date\": \"2026-01-01\"}",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a nameless project must not deploy"),
            Err(error) => assert!(
                format!("{error:?}").contains("has no `name`"),
                "the refusal must name the missing key: {error:?}"
            ),
        }
        let project = read_project(&config, dir.path(), &VarOverrides::None, true)
            .expect("a nameless project must serve locally");
        assert_eq!(project.script_name, local_default_name(dir.path()));
        assert!(
            valid_script_name(&project.script_name),
            "the fallback must pass the same check a config name passes: {:?}",
            project.script_name
        );
        // Only a missing key falls back: an invalid string is refused by
        // the charset rule, and a `name` of the wrong type is refused as
        // one — on the deploy path with the wording it always had.
        for (name, allow, fragment) in [
            ("\"Bad Name\"", true, "must contain"),
            ("\"Bad Name\"", false, "must contain"),
            ("null", true, "must be a string"),
            ("5", true, "must be a string"),
            ("null", false, "has no `name`"),
            ("5", false, "has no `name`"),
        ] {
            std::fs::write(
                dir.path().join("wrangler.json"),
                format!(
                    "{{\"name\": {name}, \"main\": \"index.js\", \
                      \"compatibility_date\": \"2026-01-01\"}}"
                ),
            )
            .unwrap();
            match read_project(&config, dir.path(), &VarOverrides::None, allow) {
                Ok(_) => panic!("a malformed name {name} must be refused"),
                Err(error) => assert!(
                    format!("{error:?}").contains(fragment),
                    "a malformed name {name} must report {fragment}: {error:?}"
                ),
            }
        }
    }

    /// The local fallback is stable for one project, distinct for two,
    /// and always a valid script name — even when two nameless projects
    /// share one explicit `--state` directory, their deployments cannot
    /// alias.
    #[test]
    fn local_default_name_is_stable_unique_and_valid() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        std::fs::create_dir(first.path().join("proj")).unwrap();
        std::fs::create_dir(second.path().join("proj")).unwrap();
        let one = local_default_name(&first.path().join("proj"));
        assert_eq!(one, local_default_name(&first.path().join("proj")));
        assert!(
            valid_script_name(&one),
            "the fallback must be servable: {one:?}"
        );
        let two = local_default_name(&second.path().join("proj"));
        assert_ne!(
            one, two,
            "same stem, different projects: {one:?} vs {two:?}"
        );
        let long = "a".repeat(100);
        std::fs::create_dir(first.path().join(&long)).unwrap();
        let trimmed = local_default_name(&first.path().join(&long));
        assert!(
            valid_script_name(&trimmed),
            "a long stem still fits: {trimmed:?}"
        );
    }

    /// An asset-only project accepts `vars` and dotenv files and ignores
    /// them, as wrangler serves them: with no Worker to hand a variable
    /// to, they never become bindings, so their values cannot leak into
    /// the generated deployment.
    #[test]
    fn asset_only_project_accepts_unused_vars() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("public")).unwrap();
        std::fs::write(dir.path().join("public/index.html"), "<h1>hi</h1>").unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"static-vars\", \"compatibility_date\": \"2026-01-01\", \
              \"assets\": {\"directory\": \"public\"}, \"vars\": {\"GREETING\": \"hello\"}}",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        for overrides in [
            VarOverrides::None,
            VarOverrides::DevVars(BTreeMap::from([("LOCAL".to_string(), "one".to_string())])),
            VarOverrides::DotEnv(BTreeMap::from([("EXTRA".to_string(), "two".to_string())])),
        ] {
            let project = read_project(&config, dir.path(), &overrides, false)
                .expect("unused vars must not stop an asset-only project");
            let bindings = project.metadata["bindings"]
                .as_array()
                .expect("bindings metadata");
            assert!(
                bindings.iter().all(|binding| {
                    binding.get("type").and_then(Value::as_str) != Some("plain_text")
                }),
                "no var may reach the deployment: {bindings:?}"
            );
        }
    }

    /// The asset-only carve-out covers `vars` and dotenv values only: a
    /// real Worker binding beside `assets` without `main` is still
    /// refused.
    #[test]
    fn asset_only_project_still_refuses_worker_bindings() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("public")).unwrap();
        std::fs::write(dir.path().join("public/index.html"), "<h1>hi</h1>").unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"static-bound\", \"compatibility_date\": \"2026-01-01\", \
              \"assets\": {\"directory\": \"public\"}, \
              \"services\": [{\"binding\": \"SVC\", \"service\": \"other\"}]}",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a Worker binding on an asset-only project must be refused"),
            Err(error) => assert!(
                format!("{error:?}").contains("cannot declare Worker bindings"),
                "the refusal must name the restriction: {error:?}"
            ),
        }
    }

    /// `d1 --local` reads the same declarations as the fleet path but
    /// without the `name` wrangler only requires when deploying. The
    /// database name or id is the local identity, so nothing falls back.
    #[test]
    fn d1_local_project_skips_name_but_remote_requires_it() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"main\": \"index.js\", \"compatibility_date\": \"2026-01-01\", \
              \"d1_databases\": [{\"binding\": \"DB\", \"database_name\": \"mydb\"}]}",
        )
        .unwrap();
        let config = Some(dir.path().join("wrangler.json"));
        match read_d1_project(config.clone()) {
            Ok(_) => panic!("the fleet path must still require `name`"),
            Err(error) => assert!(
                format!("{error:?}").contains("has no `name`"),
                "the refusal must name the missing key: {error:?}"
            ),
        }
        let project =
            read_d1_project_local(config.clone()).expect("the local path skips the `name` check");
        assert_eq!(project.databases.len(), 1);
        assert_eq!(project.databases[0].database_name, "mydb");
        assert_eq!(project.databases[0].database_identity, "mydb");
        // A `name` of the wrong type is refused on both paths: the fleet
        // path keeps its wording, the local path names the type error.
        // Only a missing key is the local default.
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": null, \"main\": \"index.js\", \
              \"compatibility_date\": \"2026-01-01\", \
              \"d1_databases\": [{\"binding\": \"DB\", \"database_name\": \"mydb\"}]}",
        )
        .unwrap();
        match read_d1_project(config.clone()) {
            Ok(_) => panic!("the fleet path must refuse a null `name`"),
            Err(error) => assert!(
                format!("{error:?}").contains("has no `name`"),
                "the fleet refusal keeps its wording: {error:?}"
            ),
        }
        match read_d1_project_local(config) {
            Ok(_) => panic!("the local path must refuse a null `name`"),
            Err(error) => assert!(
                format!("{error:?}").contains("must be a string"),
                "the local refusal names the type error: {error:?}"
            ),
        }
    }

    /// `ctx.exports` keys a workflow binding by its class name, as workerd
    /// does, so a second workflow naming the same class has no entry to be.
    /// Workerd refuses it ("configures multiple Workflows for class ...");
    /// accepting it would let the config's order decide which workflow the
    /// class shows.
    #[test]
    fn two_workflows_naming_one_class_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"wftest\", \"main\": \"index.js\", \
              \"compatibility_date\": \"2026-01-01\", \
              \"workflows\": [\
                {\"binding\": \"A\", \"name\": \"alpha\", \"class_name\": \"Shared\"}, \
                {\"binding\": \"B\", \"name\": \"beta\", \"class_name\": \"Shared\"}]}",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("two workflows on one class must be refused"),
            Err(error) => assert!(
                format!("{error:?}").contains("more than once"),
                "the refusal must name the shared class: {error:?}"
            ),
        }
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"wftest\", \"main\": \"index.js\", \
              \"compatibility_date\": \"2026-01-01\", \
              \"workflows\": [\
                {\"binding\": \"A\", \"name\": \"alpha\", \"class_name\": \"Alpha\"}, \
                {\"binding\": \"B\", \"name\": \"beta\", \"class_name\": \"Beta\"}]}",
        )
        .unwrap();
        read_project(&config, dir.path(), &VarOverrides::None, false)
            .expect("one class per workflow must parse");
    }

    /// Workerd reads a workflow class from a named export and refuses
    /// `class_name = "default"`; `ctx.exports.default` is the Worker's
    /// handler, so it cannot also be a workflow binding.
    #[test]
    fn a_workflow_class_cannot_be_the_default_export() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("wrangler.json"),
            "{\"name\": \"wftest\", \"main\": \"index.js\", \
              \"compatibility_date\": \"2026-01-01\", \
              \"workflows\": [\
                {\"binding\": \"A\", \"name\": \"alpha\", \"class_name\": \"default\"}]}",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("index.js"),
            "export default { fetch() { return new Response('ok'); } }",
        )
        .unwrap();
        let config = dir.path().join("wrangler.json");
        match read_project(&config, dir.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a workflow on the default export must be refused"),
            Err(error) => assert!(
                format!("{error:?}").contains("default"),
                "the refusal must name the default export: {error:?}"
            ),
        }
    }

    /// A fake engine CLI script: builds answer with `built_id`, inspects of
    /// that id answer with `built_content`, inspects of anything else (the
    /// content tag under contention) answer with `tagged_content`, and
    /// every tag fails the way the engine fails a lost tag race. Tests run
    /// it through `sh` rather than executing it: executing a file just
    /// written races any concurrent test's fork, which can still hold the
    /// write descriptor, and fails with ETXTBSY.
    fn fake_engine(
        dir: &Path,
        built_id: &str,
        built_content: &str,
        tagged_content: &str,
    ) -> PathBuf {
        let cli = dir.join("fake-engine");
        let script = r#"#!/bin/sh
if [ "$1" = "build" ]; then
  echo 'CELLO_TEST_BUILT_ID'
elif [ "$1" = "image" ]; then
  if [ "$5" = 'CELLO_TEST_BUILT_ID' ]; then
    echo 'CELLO_TEST_BUILT_CONTENT'
  else
    echo 'CELLO_TEST_TAGGED_CONTENT'
  fi
elif [ "$1" = "tag" ]; then
  echo "failed to create an image $3 after deleting the existing one: AlreadyExists" >&2
  exit 1
else
  echo "unexpected engine call: $*" >&2
  exit 99
fi
"#
        .replace("CELLO_TEST_BUILT_ID", built_id)
        .replace("CELLO_TEST_BUILT_CONTENT", built_content)
        .replace("CELLO_TEST_TAGGED_CONTENT", tagged_content);
        std::fs::write(&cli, script).unwrap();
        cli
    }

    fn dockerfile_project(dir: &Path) {
        std::fs::write(dir.join("Dockerfile"), "FROM scratch\n").unwrap();
    }

    fn bounds(project: &Path) -> ReadBounds {
        ReadBounds::new(project, &[]).unwrap()
    }

    fn sh(script: &Path) -> [&str; 2] {
        ["/bin/sh", script.to_str().unwrap()]
    }

    /// Link `link` to `target`: the suite already assumes a Unix host (the
    /// fake engine runs through `/bin/sh`).
    fn symlink_for_test(target: &Path, link: &Path) {
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    #[test]
    fn dockerfile_outside_the_project_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("Dockerfile"), "FROM scratch\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        let cli = fake_engine(
            project.path(),
            "fake-built-id",
            "[layer]{config}",
            "[layer]{config}",
        );
        let error = resolve_image_cli(
            &sh(&cli),
            &bounds(project.path()),
            "sub/Dockerfile",
            "config `containers[0].image`",
            None,
        )
        .expect_err("a Dockerfile outside the project must be refused, not built");
        let message = format!("{error:?}");
        assert!(
            message.contains("config `containers[0].image`")
                && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
        // An absolute path is refused without looking at the filesystem,
        // whether or not it names a file: branching on existence would leak
        // host file existence one deploy error at a time.
        for absolute in [
            outside.path().join("Dockerfile"),
            outside.path().join("no-such-dockerfile"),
        ] {
            let error = resolve_image_cli(
                &sh(&cli),
                &bounds(project.path()),
                absolute.to_str().unwrap(),
                "config `containers[0].image`",
                None,
            )
            .expect_err("an absolute image value must be refused, not built");
            let message = format!("{error:?}");
            assert!(
                message.contains("config `containers[0].image`")
                    && message.contains("must be a project-relative path"),
                "the refusal must name the key without probing: {message}"
            );
        }
        // So is a `..` path that climbs out of the project.
        std::fs::write(project.path().join("Dockerfile"), "FROM scratch\n").unwrap();
        std::fs::create_dir(project.path().join("inner")).unwrap();
        let error = resolve_image_cli(
            &sh(&cli),
            &bounds(&project.path().join("inner")),
            "../Dockerfile",
            "config `containers[0].image`",
            None,
        )
        .expect_err("a `..` image value must be refused, not built");
        let message = format!("{error:?}");
        assert!(
            message.contains("must be a project-relative path"),
            "the refusal must say the value is neither: {message}"
        );
    }

    /// An operator's read root admits a Dockerfile outside the project by
    /// absolute or `..` path, and only there: a value outside every root is
    /// still refused without probing, and a missing file or a link inside one
    /// is refused rather than pulled as a reference, with the same message as
    /// a value outside every root.
    #[test]
    fn read_roots_admit_dockerfiles_outside_the_project() {
        let tree = tempfile::tempdir().unwrap();
        let tree_path = tree.path().canonicalize().unwrap();
        let (worktree, outside) = (tree_path.join("worktree"), tree_path.join("outside"));
        let project = worktree.join("dist");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(worktree.join("images")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(worktree.join("Dockerfile"), "FROM scratch\n").unwrap();
        std::fs::write(worktree.join("images/app.Dockerfile"), "FROM scratch\n").unwrap();
        std::fs::write(outside.join("Dockerfile"), "FROM scratch\n").unwrap();
        symlink_for_test(
            &outside.join("Dockerfile"),
            &worktree.join("linked.Dockerfile"),
        );
        let content = "[layer]{config}";
        let cli = fake_engine(&tree_path, "fake-built-id", content, content);
        let widened = ReadBounds::new(&project, std::slice::from_ref(&worktree)).unwrap();
        let resolve = |bounds: &ReadBounds, image: &str| {
            resolve_image_cli(
                &sh(&cli),
                bounds,
                image,
                "config `containers[0].image`",
                None,
            )
        };
        let absolute = worktree.join("images/app.Dockerfile");
        for image in ["../Dockerfile", absolute.to_str().unwrap()] {
            resolve(&widened, image).unwrap_or_else(|error| panic!("{image}: {error:#}"));
            let error = resolve(&bounds(&project), image).expect_err(image);
            assert!(
                format!("{error:#}").contains("must be a project-relative path"),
                "{image} without the read root: {error:#}"
            );
        }
        let outside_absolute = outside.join("Dockerfile");
        let missing = worktree.join("missing.Dockerfile");
        for (image, want) in [
            (
                "../../outside/Dockerfile",
                "must be a project-relative path",
            ),
            (
                outside_absolute.to_str().unwrap(),
                "must be a project-relative path",
            ),
            (missing.to_str().unwrap(), "must be a project-relative path"),
            ("../linked.Dockerfile", "must be a project-relative path"),
        ] {
            let error = resolve(&widened, image).expect_err(image);
            assert!(format!("{error:#}").contains(want), "{image}: {error:#}");
        }
    }

    /// `.` and `..` resolve by name; `..` stops at `/`; an absolute value
    /// replaces the base; repeated and trailing slashes add nothing.
    #[test]
    fn lexical_join_resolves_by_name_alone() {
        let base = Path::new("/w/dist");
        for (value, want) in [
            ("Dockerfile", "/w/dist/Dockerfile"),
            ("./a/./b", "/w/dist/a/b"),
            ("../Dockerfile", "/w/Dockerfile"),
            ("../../../../etc/x", "/etc/x"),
            ("/abs//x/", "/abs/x"),
            ("/abs/y/../x", "/abs/x"),
        ] {
            assert_eq!(lexical_join(base, value), Path::new(want), "{value}");
        }
    }

    /// A read root must name an existing directory; a link to one counts as
    /// the directory it resolves to.
    #[test]
    fn read_roots_must_be_directories() {
        let tree = tempfile::tempdir().unwrap();
        let (project, root) = (tree.path().join("project"), tree.path().join("root"));
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(tree.path().join("file"), "").unwrap();
        symlink_for_test(&root, &tree.path().join("linked"));
        for bad in [tree.path().join("file"), tree.path().join("missing")] {
            assert!(
                ReadBounds::new(&project, std::slice::from_ref(&bad)).is_err(),
                "{}",
                bad.display()
            );
        }
        let bounds = ReadBounds::new(&project, &[tree.path().join("linked")]).unwrap();
        assert!(bounds.contains(&root.canonicalize().unwrap().join("x")));
    }

    #[test]
    fn dockerfile_through_an_in_tree_link_still_builds() {
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        std::fs::write(project.path().join("real/Dockerfile"), "FROM scratch\n").unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        let content = "[layer]{config}";
        let cli = fake_engine(project.path(), "fake-built-id", content, content);
        let reference = resolve_image_cli(
            &sh(&cli),
            &bounds(project.path()),
            "sub/Dockerfile",
            "config `containers[0].image`",
            None,
        )
        .expect("a Dockerfile behind an in-tree link still builds");
        assert_eq!(
            reference,
            crate::container::image_reference(&hex::encode(Sha256::digest(content)))
        );
    }

    #[test]
    fn tag_race_against_identical_image_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        dockerfile_project(dir.path());
        let content = "[layer-a]{config-a}";
        let cli = fake_engine(dir.path(), "fake-built-id", content, content);
        let reference = resolve_image_cli(
            &sh(&cli),
            &bounds(dir.path()),
            "Dockerfile",
            "config `containers[0].image`",
            None,
        )
        .expect("an identical image under the tag is the lost race's winner");
        assert_eq!(
            reference,
            crate::container::image_reference(&hex::encode(Sha256::digest(content)))
        );
    }

    #[test]
    fn tag_race_against_different_image_fails() {
        let dir = tempfile::tempdir().unwrap();
        dockerfile_project(dir.path());
        let cli = fake_engine(
            dir.path(),
            "fake-built-id",
            "[layer-a]{config-a}",
            "[layer-b]{config-b}",
        );
        let error = resolve_image_cli(
            &sh(&cli),
            &bounds(dir.path()),
            "Dockerfile",
            "config `containers[0].image`",
            None,
        )
        .expect_err("a different image under the tag must still fail");
        let message = format!("{error:?}");
        assert!(
            message.contains("AlreadyExists"),
            "the conflict must stay visible: {message}"
        );
    }

    #[test]
    fn deployment_versions_have_the_minted_shape() {
        assert!(crate::protocol::valid_deployment_version(
            "0123456789abcdef"
        ));
        for version in [
            "",
            "abc",
            "current.json",
            "0123456789abcde",
            "0123456789abcdef0",
            "0123456789ABCDEF",
            "zzzzzzzzzzzzzzzz",
            "0123456789abcde/",
        ] {
            assert!(
                !crate::protocol::valid_deployment_version(version),
                "{version:?} is not a minted version"
            );
        }
    }

    #[test]
    fn discard_scope_refuses_keys_outside_the_version_directory() {
        let reference = VersionRef {
            script: "app".to_string(),
            version: "0123456789abcdef".to_string(),
        };
        let prefix = "deploy/app/0123456789abcdef";
        // The version directory itself passes through.
        let inside = [
            format!("{prefix}/manifest.json"),
            format!("{prefix}/index.js"),
        ];
        assert_eq!(
            discard_deletion_scope(prefix, &inside, &reference).unwrap(),
            inside
        );
        // Everything an S3 byte-prefix listing can also return is
        // refused: a sibling version, the script's named pointer, the
        // fleet pointer, and an object at the prefix itself.
        for key in [
            "deploy/app/0123456789abcdef0/manifest.json".to_string(),
            "deploy/app/0123456789abcde/manifest.json".to_string(),
            "deploy/app/current.json".to_string(),
            "deploy/current.json".to_string(),
            prefix.to_string(),
        ] {
            let keys = [inside[0].clone(), key.clone()];
            let error = discard_deletion_scope(prefix, &keys, &reference)
                .expect_err(&format!("{key:?} is outside the version directory"));
            assert!(
                format!("{error:#}").contains("outside the version directory"),
                "unexpected error: {error:#}"
            );
        }
    }

    #[test]
    fn versions_options_parse_script_and_flags() {
        let options = versions_options_from_arguments([
            "app".to_string(),
            "--json".to_string(),
            "--bucket".to_string(),
            "s3://fleet".to_string(),
        ])
        .expect("parse")
        .expect("options");
        assert_eq!(options.script.as_deref(), Some("app"));
        assert!(options.json);
        assert_eq!(options.bucket.as_deref(), Some("s3://fleet"));
        let error = versions_options_from_arguments(["app".to_string(), "other".to_string()])
            .expect_err("two scripts must be refused");
        assert!(
            format!("{error:?}").contains("one script"),
            "the refusal must name the limit: {error:?}"
        );
        versions_options_from_arguments(["--nope".to_string()])
            .expect_err("an unknown flag must be refused");
    }

    /// Listing reads one LIST and the fleet-wide pointer: the serving
    /// version is `current`, everything else is not, and a script filter
    /// narrows the rows.
    #[tokio::test]
    async fn versions_list_marks_the_serving_version_current() {
        let bucket = crate::bucket::Bucket::for_test();
        for (script, version) in [
            ("app", "aaaaaaaaaaaaaaaa"),
            ("app", "bbbbbbbbbbbbbbbb"),
            ("other", "cccccccccccccccc"),
        ] {
            bucket
                .put(
                    &format!("deploy/{script}/{version}/manifest.json"),
                    "{}".to_string(),
                )
                .await
                .unwrap();
        }
        // Pointer-adjacent keys are not versions. The named pointer is a
        // real one: the listing reads it, so its body must decode.
        bucket
            .put(
                "deploy/app/current.json",
                serde_json::to_vec(&DeployPointer {
                    script_name: Some("app".to_string()),
                    version: "bbbbbbbbbbbbbbbb".to_string(),
                    prefix: "deploy/app/bbbbbbbbbbbbbbbb".to_string(),
                    rollout: Rollout { percent: 100 },
                    components: None,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        let pointer = DeployPointer {
            script_name: Some("app".to_string()),
            version: "bbbbbbbbbbbbbbbb".to_string(),
            prefix: "deploy/app/bbbbbbbbbbbbbbbb".to_string(),
            rollout: Rollout { percent: 100 },
            components: None,
        };
        bucket
            .put(
                crate::fleet::CURRENT_POINTER_KEY,
                serde_json::to_vec(&pointer).unwrap(),
            )
            .await
            .unwrap();
        let entries = list_versions(&bucket, None).await.unwrap();
        assert_eq!(
            entries,
            [
                ("app", "aaaaaaaaaaaaaaaa", false),
                ("app", "bbbbbbbbbbbbbbbb", true),
                ("other", "cccccccccccccccc", false),
            ]
            .into_iter()
            .map(|(script, version, current)| VersionEntry {
                script: script.to_string(),
                version: version.to_string(),
                current,
            })
            .collect::<Vec<_>>()
        );
        let entries = list_versions(&bucket, Some("other")).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].script, "other");
        assert!(!entries[0].current);
    }

    #[tokio::test]
    async fn versions_list_without_a_pointer_marks_nothing_current() {
        let bucket = crate::bucket::Bucket::for_test();
        bucket
            .put(
                "deploy/app/aaaaaaaaaaaaaaaa/manifest.json",
                "{}".to_string(),
            )
            .await
            .unwrap();
        let entries = list_versions(&bucket, None).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].current);
    }

    /// A plain `cello deploy` leaves the fleet-wide pointer without a
    /// components map while service versions stay on their named pointers:
    /// serving loads the service binding through `deploy/<service>/
    /// current.json`, and `cello discard` refuses that version, so the
    /// listing must mark it current beside the primary.
    #[tokio::test]
    async fn versions_list_marks_named_pointer_versions_current_without_a_generation() {
        let bucket = crate::bucket::Bucket::for_test();
        for (script, version) in [
            ("app", "aaaaaaaaaaaaaaaa"),
            ("app", "bbbbbbbbbbbbbbbb"),
            ("other", "cccccccccccccccc"),
        ] {
            bucket
                .put(
                    &format!("deploy/{script}/{version}/manifest.json"),
                    "{}".to_string(),
                )
                .await
                .unwrap();
        }
        // What a plain `cello deploy` of each script leaves behind: a
        // primary-only fleet pointer and one named pointer per script.
        let plain = |script: &str, version: &str| DeployPointer {
            script_name: Some(script.to_string()),
            version: version.to_string(),
            prefix: format!("deploy/{script}/{version}"),
            rollout: Rollout { percent: 100 },
            components: None,
        };
        bucket
            .put(
                crate::fleet::CURRENT_POINTER_KEY,
                serde_json::to_vec(&plain("app", "bbbbbbbbbbbbbbbb")).unwrap(),
            )
            .await
            .unwrap();
        bucket
            .put(
                "deploy/other/current.json",
                serde_json::to_vec(&plain("other", "cccccccccccccccc")).unwrap(),
            )
            .await
            .unwrap();
        let entries = list_versions(&bucket, None).await.unwrap();
        assert_eq!(
            entries,
            [
                ("app", "aaaaaaaaaaaaaaaa", false),
                ("app", "bbbbbbbbbbbbbbbb", true),
                ("other", "cccccccccccccccc", true),
            ]
            .into_iter()
            .map(|(script, version, current)| VersionEntry {
                script: script.to_string(),
                version: version.to_string(),
                current,
            })
            .collect::<Vec<_>>()
        );
        // The listing agrees with `discard`: the named version is
        // protected, so discarding it is refused as the activated version
        // of its script.
        let error = discard(
            &bucket,
            &[VersionRef {
                script: "other".to_string(),
                version: "cccccccccccccccc".to_string(),
            }],
        )
        .await
        .expect_err("a named-pointer version must be discard-protected");
        assert!(
            format!("{error:?}").contains("activated version of that script"),
            "the refusal must name the named pointer: {error:?}"
        );
    }

    fn secret_manifest(script: &str, version: &str, name: &str, value: &str) -> Manifest {
        Manifest {
            schema_version: 1,
            version: version.to_string(),
            script_name: script.to_string(),
            main_module: Some("index.js".to_string()),
            do_classes: Vec::new(),
            sqlite_classes: Vec::new(),
            modules: Vec::new(),
            assets: None,
            crons: Vec::new(),
            queue_consumers: Vec::new(),
            containers: Vec::new(),
            fence_image: None,
            required_features: vec![FEATURE_SECRET_TEXT_V1.to_string()],
            raw_metadata: json!({
                "bindings": [{"type": "secret_text", "name": name, "text": value}]
            }),
        }
    }

    async fn put_secret_manifest(
        bucket: &crate::bucket::Bucket,
        script: &str,
        version: &str,
        name: &str,
        value: &str,
    ) {
        bucket
            .put(
                &format!("deploy/{script}/{version}/manifest.json"),
                serde_json::to_vec(&secret_manifest(script, version, name, value)).unwrap(),
            )
            .await
            .unwrap();
    }

    fn deployment_pointer(
        script: &str,
        version: &str,
        components: Option<BTreeMap<String, ComponentRef>>,
    ) -> DeployPointer {
        DeployPointer {
            script_name: Some(script.to_string()),
            version: version.to_string(),
            prefix: format!("deploy/{script}/{version}"),
            rollout: Rollout { percent: 100 },
            components,
        }
    }

    async fn put_pointer(bucket: &crate::bucket::Bucket, key: &str, pointer: &DeployPointer) {
        bucket
            .put(key, serde_json::to_vec(pointer).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn inherited_secrets_follow_the_active_fleet_pointer() {
        let bucket = crate::bucket::Bucket::for_test();
        put_secret_manifest(&bucket, "app", "bbbbbbbbbbbbbbbb", "NEW", "new-secret").await;
        put_secret_manifest(&bucket, "app", "aaaaaaaaaaaaaaaa", "OLD", "old-secret").await;
        // The named pointer is stale (or absent) during the deploy crash
        // window after the fleet pointer commits; the fleet pointer wins.
        let stale = deployment_pointer("app", "aaaaaaaaaaaaaaaa", None);
        put_pointer(&bucket, "deploy/app/current.json", &stale).await;
        let fleet = deployment_pointer("app", "bbbbbbbbbbbbbbbb", None);
        put_pointer(&bucket, crate::fleet::CURRENT_POINTER_KEY, &fleet).await;
        assert_eq!(
            inherited_secrets(&bucket, "app").await.unwrap(),
            BTreeMap::from([("NEW".to_string(), "new-secret".to_string())]),
            "the fleet pointer's primary version inherits, not a stale named pointer"
        );
        bucket.delete("deploy/app/current.json").await.unwrap();
        assert_eq!(
            inherited_secrets(&bucket, "app").await.unwrap(),
            BTreeMap::from([("NEW".to_string(), "new-secret".to_string())]),
            "an absent named pointer must not hide the committed fleet pointer"
        );
        bucket
            .delete("deploy/app/bbbbbbbbbbbbbbbb/manifest.json")
            .await
            .unwrap();
        let error = inherited_secrets(&bucket, "app")
            .await
            .expect_err("a missing manifest must not inherit nothing");
        assert!(
            format!("{error:#}").contains("read active deployment manifest"),
            "unexpected error: {error:#}"
        );
    }

    #[tokio::test]
    async fn inherited_secrets_resolve_generations_and_legacy_named_pointers() {
        let bucket = crate::bucket::Bucket::for_test();
        put_secret_manifest(&bucket, "app", "aaaaaaaaaaaaaaaa", "APP_SECRET", "app").await;
        put_secret_manifest(
            &bucket,
            "helper",
            "cccccccccccccccc",
            "HELPER_SECRET",
            "helper",
        )
        .await;
        // A stale named pointer under an activated generation is ignored.
        let stale_helper = deployment_pointer("helper", "zzzzzzzzzzzzzzzz", None);
        put_pointer(&bucket, "deploy/helper/current.json", &stale_helper).await;
        let components = BTreeMap::from([
            (
                "app".to_string(),
                ComponentRef {
                    version: "aaaaaaaaaaaaaaaa".to_string(),
                    prefix: "deploy/app/aaaaaaaaaaaaaaaa".to_string(),
                },
            ),
            (
                "helper".to_string(),
                ComponentRef {
                    version: "cccccccccccccccc".to_string(),
                    prefix: "deploy/helper/cccccccccccccccc".to_string(),
                },
            ),
        ]);
        let generation = deployment_pointer("app", "aaaaaaaaaaaaaaaa", Some(components));
        put_pointer(&bucket, crate::fleet::CURRENT_POINTER_KEY, &generation).await;
        assert_eq!(
            inherited_secrets(&bucket, "helper").await.unwrap(),
            BTreeMap::from([("HELPER_SECRET".to_string(), "helper".to_string())]),
            "a component resolves from the generation, not its stale named pointer"
        );
        assert!(
            inherited_secrets(&bucket, "newcomer")
                .await
                .unwrap()
                .is_empty(),
            "a script outside the activated generation has nothing active to inherit"
        );

        // Under a legacy pointer the primary comes from the top-level
        // fields and every other script resolves through its named pointer.
        let helper_pointer = deployment_pointer("helper", "cccccccccccccccc", None);
        put_pointer(&bucket, "deploy/helper/current.json", &helper_pointer).await;
        let legacy = deployment_pointer("app", "aaaaaaaaaaaaaaaa", None);
        put_pointer(&bucket, crate::fleet::CURRENT_POINTER_KEY, &legacy).await;
        assert_eq!(
            inherited_secrets(&bucket, "helper").await.unwrap(),
            BTreeMap::from([("HELPER_SECRET".to_string(), "helper".to_string())])
        );
        assert!(
            inherited_secrets(&bucket, "newcomer")
                .await
                .unwrap()
                .is_empty(),
            "a new script with no named pointer inherits nothing"
        );
        assert_eq!(
            inherited_secrets(&bucket, "app").await.unwrap(),
            BTreeMap::from([("APP_SECRET".to_string(), "app".to_string())])
        );
    }

    #[tokio::test]
    async fn prepare_deploy_overrides_merges_explicit_and_inherited_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let config = deploy_secrets_project(dir.path(), "");
        let bucket = crate::bucket::Bucket::for_test();
        put_secret_manifest(
            &bucket,
            "secret-app",
            "bbbbbbbbbbbbbbbb",
            "INHERITED",
            "old",
        )
        .await;
        let pointer = deployment_pointer("secret-app", "bbbbbbbbbbbbbbbb", None);
        put_pointer(&bucket, crate::fleet::CURRENT_POINTER_KEY, &pointer).await;
        let mut options = Options {
            config: Some(config),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: true,
            json: false,
            vars: VarOverrides::Secrets {
                explicit: BTreeMap::from([("EXPLICIT".to_string(), "new".to_string())]),
                inherited: BTreeMap::new(),
            },
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        };
        prepare_deploy_overrides(&bucket, &mut options)
            .await
            .unwrap();
        match options.vars {
            VarOverrides::Secrets {
                explicit,
                inherited,
            } => {
                assert_eq!(
                    explicit,
                    BTreeMap::from([("EXPLICIT".to_string(), "new".to_string())])
                );
                assert_eq!(
                    inherited,
                    BTreeMap::from([("INHERITED".to_string(), "old".to_string())])
                );
            }
            _ => panic!("prepare_deploy_overrides must keep secret overrides"),
        }
    }

    #[test]
    fn durable_object_binding_with_foreign_script_name_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let config = project.path().join("wrangler.json");
        std::fs::write(project.path().join("b.js"), "export default {};\n").unwrap();
        std::fs::write(
            &config,
            r#"{"name": "b", "main": "b.js", "no_bundle": true,
                "durable_objects": {"bindings": [{"name": "COUNTER", "class_name": "Counter", "script_name": "a"}]}}"#,
        )
        .unwrap();
        let error = match read_project(&config, project.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a durable object binding naming another script must be refused"),
            Err(error) => error,
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("script_name"),
            "the refusal must name `script_name`: {message}"
        );
    }

    #[test]
    fn durable_object_binding_with_own_script_name_is_local() {
        let project = tempfile::tempdir().unwrap();
        let config = project.path().join("wrangler.json");
        std::fs::write(project.path().join("b.js"), "export default {};\n").unwrap();
        std::fs::write(
            &config,
            r#"{"name": "b", "main": "b.js", "no_bundle": true,
                "durable_objects": {"bindings": [{"name": "COUNTER", "class_name": "Counter", "script_name": "b"}]},
                "migrations": [{"tag": "v1", "new_sqlite_classes": ["Counter"]}]}"#,
        )
        .unwrap();
        let parsed = read_project(&config, project.path(), &VarOverrides::None, false)
            .expect("a binding naming its own script is local and must parse");
        assert_eq!(parsed.script_name, "b");
        assert!(parsed.do_classes.iter().any(|class| class == "Counter"));
    }

    #[test]
    fn durable_object_binding_with_non_string_script_name_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let config = project.path().join("wrangler.json");
        std::fs::write(project.path().join("b.js"), "export default {};\n").unwrap();
        std::fs::write(
            &config,
            r#"{"name": "b", "main": "b.js", "no_bundle": true,
                "durable_objects": {"bindings": [{"name": "COUNTER", "class_name": "Counter", "script_name": 5}]}}"#,
        )
        .unwrap();
        let error = match read_project(&config, project.path(), &VarOverrides::None, false) {
            Ok(_) => panic!("a non-string `script_name` must be refused, not treated as absent"),
            Err(error) => error,
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("script_name"),
            "the refusal must name `script_name`: {message}"
        );
    }

    #[test]
    fn unsupported_compatibility_flags_are_refused_at_deploy() {
        for flag in [
            "import_defer",
            "connect_handler_starttls",
            "connect_handler_immediate_tls",
            "udp_ingress",
        ] {
            let project = tempfile::tempdir().unwrap();
            let config = project.path().join("wrangler.json");
            std::fs::write(project.path().join("b.js"), "export default {};\n").unwrap();
            std::fs::write(
                &config,
                format!(
                    r#"{{"name": "b", "main": "b.js", "no_bundle": true,
                        "compatibility_flags": ["{flag}"]}}"#
                ),
            )
            .unwrap();
            let error = match read_project(&config, project.path(), &VarOverrides::None, false) {
                Ok(_) => panic!("`{flag}` must be refused instead of accepted as a no-op"),
                Err(error) => error,
            };
            let message = format!("{error:?}");
            assert!(
                message.contains(flag) && message.contains("not supported"),
                "the refusal must name `{flag}`: {message}"
            );
        }
    }

    #[test]
    fn dateless_and_new_date_fetch_configs_are_accepted_at_deploy() {
        for (extra, label) in [
            ("", "dateless"),
            (r#", "compatibility_date": "2026-12-16""#, "2026-12-16"),
            (
                r#", "compatibility_date": "2026-12-16", "compatibility_flags": ["no_udp_ingress"]"#,
                "explicit no_udp_ingress",
            ),
            (
                r#", "compatibility_flags": ["wasm_esm_integration_builtins"]"#,
                "wasm flag without builtin imports",
            ),
        ] {
            let project = tempfile::tempdir().unwrap();
            let config = project.path().join("wrangler.json");
            std::fs::write(
                project.path().join("b.js"),
                "export default { fetch() { return new Response('ok'); } };\n",
            )
            .unwrap();
            std::fs::write(
                &config,
                format!(r#"{{"name": "b", "main": "b.js", "no_bundle": true{extra}}}"#),
            )
            .unwrap();
            read_project(&config, project.path(), &VarOverrides::None, false)
                .unwrap_or_else(|error| panic!("{label} config must be accepted: {error:?}"));
        }
    }

    #[test]
    fn deploy_refuses_wasm_module_importing_builtin_namespace() {
        let project = tempfile::tempdir().unwrap();
        let config = project.path().join("wrangler.json");
        std::fs::write(
            project.path().join("worker.js"),
            "export default { fetch() { return new Response('ok'); } };\n",
        )
        .unwrap();
        std::fs::write(
            &config,
            r#"{"name": "wasm-builtin", "main": "worker.js", "no_bundle": true,
                "compatibility_flags": ["wasm_esm_integration_builtins"]}"#,
        )
        .unwrap();
        let options = Options {
            config: Some(config),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: true,
            json: false,
            vars: VarOverrides::None,
            local_images: true,
            sourcemap: None,
            no_activate: false,
            read_roots: Vec::new(),
        };
        build(&options).expect("the flag alone must not fail the build");
        std::fs::write(
            project.path().join("builtin.wasm"),
            crate::wasm_builtins::wasm_importing_builtin(),
        )
        .unwrap();
        let error = match build(&options) {
            Ok(_) => panic!("builtin import must be refused at compile"),
            Err(error) => error,
        };
        let message = format!("{error:#}");
        assert!(
            message.contains("wasm:js-string") && message.contains("wasm_esm_integration_builtins"),
            "the refusal must name the namespace and flag: {message}"
        );
    }
}

#[cfg(test)]
mod sourcemap_tests {
    use super::*;

    /// The marker statement's line (1-based) in the bundle fixture's entry.
    const MARKER_LINE: u32 = 4;

    /// A source outside the root is a `../` path from the root and one that
    /// does not resolve is its file name: the map never carries the host's
    /// absolute layout.
    #[test]
    fn sources_outside_the_root_name_no_host_path() {
        let tree = tempfile::tempdir().unwrap();
        let base = tree.path().canonicalize().unwrap();
        let root = base.join("project");
        let outdir = base.join("out");
        for dir in [root.join("src"), base.join("shared"), outdir.clone()] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(root.join("src/entry.js"), "").unwrap();
        std::fs::write(base.join("shared/util.js"), "").unwrap();
        assert_eq!(
            rebase_map_source(&root, &outdir, "../project/src/entry.js"),
            "src/entry.js"
        );
        assert_eq!(
            rebase_map_source(&root, &outdir, "../shared/util.js"),
            "../shared/util.js"
        );
        let absolute = base.join("shared/util.js");
        assert_eq!(
            rebase_map_source(&root, &outdir, absolute.to_str().unwrap()),
            "../shared/util.js"
        );
        assert_eq!(
            rebase_map_source(&root, &outdir, "../../gone/secret/missing.js"),
            "missing.js"
        );
    }

    fn test_options(config: &Path, sourcemap: Option<PathBuf>) -> Options {
        Options {
            config: Some(config.to_path_buf()),
            bucket: None,
            endpoint: None,
            region: None,
            dry_run: true,
            json: false,
            vars: VarOverrides::None,
            local_images: false,
            sourcemap,
            no_activate: false,
            read_roots: Vec::new(),
        }
    }

    /// Whether the esbuild binary `run_esbuild` would use answers. Tests that
    /// bundle return early without it, so a machine without esbuild still runs
    /// the suite; the Docker test stage installs esbuild, so CI runs them.
    /// Whether this kernel confines esbuild's reads (Landlock).
    fn esbuild_confined() -> bool {
        confine::ReadConfinement::beneath(&[Path::new("/")], Path::new("/bin/sh"))
            .is_ok_and(|confinement| confinement.confines())
    }

    fn esbuild_available() -> bool {
        let binary = std::env::var("CELLO_ESBUILD").unwrap_or_else(|_| "esbuild".to_string());
        Command::new(binary)
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
    }

    fn write_bundle_fixture(root: &Path) {
        std::fs::write(
            root.join("wrangler.json"),
            r#"{"name": "maptest", "main": "entry.js"}"#,
        )
        .unwrap();
        std::fs::write(
            root.join("entry.js"),
            "import { answer } from \"./dep.js\";\n\
             export default {\n\
             \x20 async fetch() {\n\
             \x20\x20\x20\x20return Response.json({ answer: answer() });\n\
             \x20 },\n\
             };\n",
        )
        .unwrap();
        std::fs::write(
            root.join("dep.js"),
            "export function answer() {\n  return 42;\n}\n",
        )
        .unwrap();
    }

    /// One decoded mapping with an original position.
    struct DecodedSegment {
        source: String,
        /// 0-based, as the v3 format stores it.
        src_line: u32,
    }

    /// A minimal base64-VLQ decoder over a v3 `mappings` string: enough to
    /// check which original line a generated position maps to, without a new
    /// dependency.
    fn decode_mappings(map: &Value) -> Vec<DecodedSegment> {
        let sources: Vec<String> = map
            .get("sources")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|source| source.as_str().map(str::to_string))
            .collect();
        let mappings = map.get("mappings").and_then(Value::as_str).unwrap_or("");
        let mut out = Vec::new();
        let mut src_index = 0i64;
        let mut src_line = 0i64;
        for line in mappings.split(';') {
            for segment in line.split(',') {
                if segment.is_empty() {
                    continue;
                }
                let fields = decode_segment(segment);
                if fields.len() >= 4 {
                    src_index += fields[1];
                    src_line += fields[2];
                    if let Some(source) = sources.get(src_index as usize) {
                        out.push(DecodedSegment {
                            source: source.clone(),
                            src_line: src_line as u32,
                        });
                    }
                }
            }
        }
        out
    }

    fn decode_segment(segment: &str) -> Vec<i64> {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut values = Vec::new();
        let mut value = 0i64;
        let mut shift = 0u32;
        for byte in segment.bytes() {
            let digit = ALPHABET
                .iter()
                .position(|candidate| *candidate == byte)
                .expect("mappings are base64") as i64;
            let continues = digit & 32 != 0;
            value |= (digit & 31) << shift;
            shift += 5;
            if !continues {
                let decoded = value >> 1;
                values.push(if value & 1 != 0 { -decoded } else { decoded });
                value = 0;
                shift = 0;
            }
        }
        values
    }

    #[test]
    fn sourcemap_flag_parses() {
        let options =
            options_from_arguments(["--sourcemap".to_string(), "out/worker.js.map".to_string()])
                .unwrap()
                .unwrap();
        assert_eq!(options.sourcemap, Some(PathBuf::from("out/worker.js.map")));
        let options = options_from_arguments(Vec::<String>::new())
            .unwrap()
            .unwrap();
        assert_eq!(options.sourcemap, None);
        assert!(options_from_arguments(["--sourcemap".to_string()]).is_err());
    }

    #[test]
    fn strip_sourcemap_comment_only_strips_the_trailing_line() {
        let plain = b"(() => {\n  console.log(1);\n})();\n".to_vec();
        let linked = [
            plain.clone(),
            b"//# sourceMappingURL=index.js.map\n".to_vec(),
        ]
        .concat();
        assert_eq!(strip_sourcemap_comment(linked), plain);
        assert_eq!(strip_sourcemap_comment(plain.clone()), plain);
        // A comment-looking line that is not trailing stays: stripping it
        // would corrupt a bundle that merely mentions the marker.
        let embedded = b"//# sourceMappingURL=index.js.map\nconsole.log(1);\n".to_vec();
        assert_eq!(strip_sourcemap_comment(embedded.clone()), embedded);
    }

    #[test]
    fn sourcemap_flag_leaves_deployed_bytes_identical() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        write_bundle_fixture(root.path());
        let config = root.path().join("wrangler.json");
        let plain = build(&test_options(&config, None)).unwrap();
        let mapped = build(&test_options(
            &config,
            Some(root.path().join("worker.js.map")),
        ))
        .unwrap();
        assert_eq!(plain.modules, mapped.modules);
        assert_eq!(plain.version, mapped.version);
        let bundle = &plain.modules[0].1;
        assert!(
            !bundle
                .windows(b"sourceMappingURL".len())
                .any(|window| window == b"sourceMappingURL"),
            "deployed bytes must not reference the map"
        );
        assert!(mapped.sourcemap.is_some());
    }

    #[test]
    fn sourcemap_points_at_the_marker_line() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        write_bundle_fixture(root.path());
        let map_path = root.path().join("worker.js.map");
        let built = build(&test_options(
            &root.path().join("wrangler.json"),
            Some(map_path.clone()),
        ))
        .unwrap();
        let map = built.sourcemap.as_ref().expect("esbuild run emits a map");
        write_sourcemap(
            &test_options(&root.path().join("wrangler.json"), Some(map_path.clone())),
            &built,
        )
        .unwrap();
        let stored = std::fs::read(&map_path).unwrap();
        assert_eq!(stored, *map);
        let parsed: Value = serde_json::from_slice(&stored).unwrap();
        assert_eq!(parsed.get("version").and_then(Value::as_u64), Some(3));
        // Every source resolves to a project file: the map must not name the
        // deleted esbuild tempdir.
        let sources = parsed
            .get("sources")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        assert!(!sources.is_empty());
        for source in &sources {
            let name = source.as_str().unwrap();
            assert!(
                root.path().join(name).is_file(),
                "map source {name:?} resolves under the project root"
            );
        }
        // The marker statement maps back to its own line in the entry.
        let segments = decode_mappings(&parsed);
        assert!(
            segments
                .iter()
                .any(|segment| segment.source == "entry.js" && segment.src_line == MARKER_LINE - 1),
            "a mapping names entry.js line {MARKER_LINE}"
        );
        // And the map is not one line repeated: the dependency maps too.
        assert!(
            segments.iter().any(|segment| segment.source == "dep.js"),
            "a mapping names dep.js"
        );
    }

    #[test]
    fn sourcemap_no_bundle_project_warns_and_writes_nothing() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("wrangler.json"),
            r#"{"name": "maptest", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        std::fs::write(root.path().join("entry.js"), "export default {};\n").unwrap();
        let map_path = root.path().join("worker.js.map");
        let options = test_options(&root.path().join("wrangler.json"), Some(map_path.clone()));
        let built = build(&options).unwrap();
        assert_eq!(built.modules[0].1, b"export default {};\n".to_vec());
        assert_eq!(built.sourcemap, None);
        write_sourcemap(&options, &built).unwrap();
        assert!(!map_path.exists());
    }

    /// A `no_bundle` entry deploys as written, so its sibling `<entry>.map`
    /// — the caller's toolchain owns both — is collected and rebased like
    /// the bundled map: relative sources resolve against the entry's own
    /// directory.
    #[test]
    fn sourcemap_no_bundle_sibling_map_is_written_rebased() {
        let tree = tempfile::tempdir().unwrap();
        let base = tree.path().canonicalize().unwrap();
        let root = base.join("project");
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(base.join("shared")).unwrap();
        std::fs::write(
            root.join("wrangler.json"),
            r#"{"name": "maptest", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        std::fs::write(root.join("entry.js"), "export default {};\n").unwrap();
        std::fs::write(root.join("src/app.ts"), "export {};\n").unwrap();
        std::fs::write(base.join("shared/util.ts"), "export {};\n").unwrap();
        std::fs::write(
            root.join("entry.js.map"),
            r#"{"version":3,"sources":["src/app.ts","../shared/util.ts","missing/gone.ts"],"mappings":"AAAA"}"#,
        )
        .unwrap();
        let map_path = root.join("worker.js.map");
        let options = test_options(&root.join("wrangler.json"), Some(map_path.clone()));
        let built = build(&options).unwrap();
        // The deployed module is the entry as written.
        assert_eq!(built.modules[0].1, b"export default {};\n".to_vec());
        let map = built
            .sourcemap
            .as_ref()
            .expect("a no_bundle sibling map is collected");
        write_sourcemap(&options, &built).unwrap();
        let stored = std::fs::read(&map_path).unwrap();
        assert_eq!(stored, *map);
        let parsed: Value = serde_json::from_slice(&stored).unwrap();
        assert_eq!(parsed.get("version").and_then(Value::as_u64), Some(3));
        assert_eq!(parsed.get("mappings").and_then(Value::as_str), Some("AAAA"));
        let sources = parsed
            .get("sources")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let names: Vec<&str> = sources.iter().filter_map(Value::as_str).collect();
        assert_eq!(
            names,
            ["src/app.ts", "../shared/util.ts", "missing/gone.ts"]
        );
    }

    /// Collecting the sibling map changes nothing about the deployment: the
    /// flag only adds the local file.
    #[test]
    fn sourcemap_no_bundle_leaves_deployed_bytes_identical() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("wrangler.json"),
            r#"{"name": "maptest", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let entry = b"export default {};\n//# sourceMappingURL=entry.js.map\n".to_vec();
        std::fs::write(root.path().join("entry.js"), &entry).unwrap();
        std::fs::write(
            root.path().join("entry.js.map"),
            r#"{"version":3,"sources":["entry.ts"],"mappings":"AAAA"}"#,
        )
        .unwrap();
        let config = root.path().join("wrangler.json");
        let plain = build(&test_options(&config, None)).unwrap();
        let mapped = build(&test_options(
            &config,
            Some(root.path().join("worker.js.map")),
        ))
        .unwrap();
        assert_eq!(plain.modules, mapped.modules);
        assert_eq!(plain.version, mapped.version);
        // The caller's bytes deploy untouched, trailing comment included:
        // Cello never rewrites a pre-bundled entry.
        assert_eq!(plain.modules[0].1, entry);
        assert!(mapped.sourcemap.is_some());
    }

    /// A `no_bundle` project whose entry sits at `main`, built with
    /// `--sourcemap`: the deploy must succeed and deploy the entry as
    /// written, whatever the sibling map is. Returns the collected map.
    fn build_no_bundle_with_map(root: &Path, main: &str) -> Option<Vec<u8>> {
        std::fs::write(
            root.join("wrangler.json"),
            format!(r#"{{"name": "maptest", "main": "{main}", "no_bundle": true}}"#),
        )
        .unwrap();
        let options = test_options(&root.join("wrangler.json"), Some(root.join("out.js.map")));
        let built = build(&options).expect("a sibling map never fails the deploy");
        assert_eq!(built.modules[0].1, b"export default {};\n".to_vec());
        built.sourcemap
    }

    /// The sibling map comes from a tree the deploy's caller controls, so
    /// nothing about it may fail the deploy or reach outside the tree: a
    /// symlink (even to a valid map), a FIFO (which must not block the
    /// open), an oversize file, invalid JSON, and JSON that is not a v3
    /// map all warn and collect nothing.
    #[test]
    fn sourcemap_no_bundle_hostile_sibling_is_skipped() {
        const VALID: &str = r#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#;
        /// Plants the sibling at the map path; the second path is a
        /// directory outside the project tree.
        type Plant = fn(&Path, &Path);
        let cases: [(&str, Plant); 7] = [
            ("symlink to a valid map outside the tree", |map, outside| {
                std::fs::write(outside.join("victim.map"), VALID).unwrap();
                std::os::unix::fs::symlink(outside.join("victim.map"), map).unwrap();
            }),
            ("FIFO", |map, _| {
                nix::unistd::mkfifo(map, nix::sys::stat::Mode::S_IRWXU).unwrap();
            }),
            ("directory", |map, _| std::fs::create_dir(map).unwrap()),
            ("oversize", |map, _| {
                let file = std::fs::File::create(map).unwrap();
                file.set_len(SIBLING_MAP_MAX_BYTES + 1).unwrap();
            }),
            ("invalid JSON", |map, _| {
                std::fs::write(map, b"\x00garbage").unwrap()
            }),
            ("JSON that is not a map", |map, _| {
                std::fs::write(map, r#"{"secret":"x","sources":["a.ts"]}"#).unwrap();
            }),
            ("non-string sources", |map, _| {
                std::fs::write(map, r#"{"version":3,"sources":[7],"mappings":""}"#).unwrap();
            }),
        ];
        for (label, plant) in cases {
            let tree = tempfile::tempdir().unwrap();
            let (root, outside) = (tree.path().join("project"), tree.path().join("outside"));
            std::fs::create_dir_all(&root).unwrap();
            std::fs::create_dir_all(&outside).unwrap();
            std::fs::write(root.join("entry.js"), "export default {};\n").unwrap();
            plant(&root.join("entry.js.map"), &outside);
            assert_eq!(
                build_no_bundle_with_map(&root, "entry.js"),
                None,
                "{label}: the sibling must be skipped"
            );
        }
    }

    /// A directory symlink on the entry's path leads outside the project.
    /// The entry itself is refused before the sibling is ever considered;
    /// the sibling reader's own containment is pinned directly below it,
    /// as defense in depth.
    #[test]
    fn sourcemap_no_bundle_sibling_outside_the_root_is_skipped() {
        let tree = tempfile::tempdir().unwrap();
        let (root, outside) = (tree.path().join("project"), tree.path().join("outside"));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("entry.js"), "export default {};\n").unwrap();
        std::fs::write(
            outside.join("entry.js.map"),
            r#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#,
        )
        .unwrap();
        std::os::unix::fs::symlink(&outside, root.join("sub")).unwrap();
        std::fs::write(
            root.join("wrangler.json"),
            r#"{"name": "maptest", "main": "sub/entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let error = refused(
            build(&test_options(
                &root.join("wrangler.json"),
                Some(root.join("out.js.map")),
            )),
            "an entry outside the project must be refused with its sibling",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `main`") && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
        assert_eq!(
            sibling_sourcemap(&outside.join("entry.js"), &root),
            None,
            "the sibling reader must skip an entry outside the root on its own"
        );
    }

    /// Sibling sources resolve lexically against the entry's directory,
    /// with `sourceRoot` folded in and dropped; absolute paths and URLs
    /// keep only their file name, whether or not they exist on the host,
    /// so the stored map answers nothing about the host's files.
    #[test]
    fn sibling_map_sources_resolve_without_touching_the_host() {
        let existing = std::env::current_exe().unwrap();
        let map = serde_json::to_vec(&json!({
            "version": 3,
            "sourceRoot": "../src/",
            "sources": [
                "app.ts",
                "./lib/../util.ts",
                "../../../outside.ts",
                existing.to_str().unwrap(),
                "/definitely/missing/gone.ts",
                "webpack://pkg/./mod.ts",
            ],
            "mappings": "AAAA",
        }))
        .unwrap();
        let rebased = rebase_sibling_map(&map, Path::new("dist/worker")).unwrap();
        let parsed: Value = serde_json::from_slice(&rebased).unwrap();
        assert!(
            parsed.get("sourceRoot").is_none(),
            "sourceRoot is folded in"
        );
        let sources: Vec<&str> = parsed["sources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let exe_name = existing.file_name().unwrap().to_str().unwrap();
        assert_eq!(
            sources,
            [
                "dist/src/app.ts",
                "dist/src/util.ts",
                "../outside.ts",
                exe_name,
                "gone.ts",
                "mod.ts",
            ]
        );
    }

    #[test]
    fn service_binding_with_invalid_target_name_fails_at_deploy() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("wrangler.json"),
            r#"{"name": "svctest", "main": "entry.js", "no_bundle": true, "services": [{"binding": "SB", "service": "__cello-runtime"}]}"#,
        )
        .unwrap();
        std::fs::write(root.path().join("entry.js"), "export default {};\n").unwrap();
        let error = match build(&test_options(&root.path().join("wrangler.json"), None)) {
            Ok(_) => panic!("an undeployable service target must fail the deploy, not the boot"),
            Err(error) => error,
        };
        let message = format!("{error:?}");
        assert!(
            message.contains("__cello-runtime"),
            "the refusal must name the bad target: {message}"
        );
    }

    /// Link `link` to `target`: the suite already assumes a Unix host (the
    /// fake engine runs through `/bin/sh`).
    fn symlink_for_test(target: &Path, link: &Path) {
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    /// The error of a result that must be one, for success types without
    /// `Debug` (`expect_err` needs it).
    fn refused<T>(result: anyhow::Result<T>, message: &str) -> anyhow::Error {
        match result {
            Ok(_) => panic!("{message}"),
            Err(error) => error,
        }
    }

    /// The metafile check: every file input must resolve inside the root.
    /// Namespaced inputs read no file and pass; a `..` path, an absolute
    /// path, and a link out of the tree are refused; an in-tree link passes.
    #[test]
    fn bundle_inputs_outside_the_project_are_refused() {
        let tree = tempfile::tempdir().unwrap();
        let (root, outside) = (tree.path().join("project"), tree.path().join("outside"));
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(root.join("src/app.js"), "").unwrap();
        std::fs::write(outside.join("secret.js"), "").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("out-link")).unwrap();
        std::os::unix::fs::symlink(root.join("src"), root.join("in-link")).unwrap();
        let root = canonical_project_root(&root).unwrap();
        let meta = |inputs: &[&str]| {
            let inputs: serde_json::Map<String, Value> = inputs
                .iter()
                .map(|name| (name.to_string(), json!({})))
                .collect();
            serde_json::to_vec(&json!({ "inputs": inputs })).unwrap()
        };
        let inside = meta(&[
            "src/app.js",
            "in-link/app.js",
            "(disabled):fs",
            "dataurl:data:text/plain,x",
        ]);
        contain_bundle_inputs(&ReadBounds::new(&root, &[]).unwrap(), &inside)
            .expect("in-tree inputs pass");
        let absolute = outside.join("secret.js");
        for escaping in [
            "../outside/secret.js",
            absolute.to_str().unwrap(),
            "out-link/secret.js",
        ] {
            let error = contain_bundle_inputs(
                &ReadBounds::new(&root, &[]).unwrap(),
                &meta(&["src/app.js", escaping]),
            )
            .expect_err(escaping);
            assert!(
                format!("{error:#}").contains("escapes the project directory"),
                "{escaping}: {error:#}"
            );
        }
        assert!(
            contain_bundle_inputs(
                &ReadBounds::new(&root, &[]).unwrap(),
                &meta(&["src/gone.js"])
            )
            .is_err(),
            "an unresolvable file input fails closed"
        );
        // A name spelled like a namespace is skipped only when it names
        // nothing: a real path is checked like any other.
        std::os::unix::fs::symlink(outside.join("secret.js"), root.join("ns:x")).unwrap();
        std::os::unix::fs::symlink(outside.join("secret.js"), root.join("(x).js")).unwrap();
        for disguised in ["ns:x", "(x).js"] {
            let error =
                contain_bundle_inputs(&ReadBounds::new(&root, &[]).unwrap(), &meta(&[disguised]))
                    .expect_err(disguised);
            assert!(
                format!("{error:#}").contains("escapes the project directory"),
                "{disguised}: {error:#}"
            );
        }
    }

    /// End to end through esbuild: an import that climbs out of the
    /// project, one through a directory link out of it, and a JSON import
    /// from outside all fail the build, while in-tree imports (through an
    /// in-tree link too) still bundle.
    #[test]
    fn bundled_imports_outside_the_project_are_refused() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        let tree = tempfile::tempdir().unwrap();
        let (root, outside) = (tree.path().join("project"), tree.path().join("outside"));
        std::fs::create_dir_all(root.join("lib")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret.js"), "export default 'OUTSIDE';\n").unwrap();
        std::fs::write(outside.join("data.json"), "{\"secret\": \"OUTSIDE\"}\n").unwrap();
        std::fs::write(root.join("lib/ok.js"), "export const ok = 1;\n").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("ext")).unwrap();
        std::os::unix::fs::symlink(root.join("lib"), root.join("alias")).unwrap();
        std::fs::write(
            root.join("wrangler.json"),
            r#"{"name": "contain", "main": "entry.js"}"#,
        )
        .unwrap();
        let config = root.join("wrangler.json");
        let entry = |import: &str| {
            std::fs::write(
                root.join("entry.js"),
                format!(
                    "import x from {import:?};\n\
                     export default {{ fetch() {{ return new Response(JSON.stringify(x)); }} }};\n"
                ),
            )
            .unwrap();
        };
        // Confined, esbuild cannot read the file at all; unconfined, the
        // metafile check refuses what it read.
        let expected = if esbuild_confined() {
            "permission denied"
        } else {
            "escapes the project directory"
        };
        for import in [
            "../outside/secret.js",
            "./ext/secret.js",
            "../outside/data.json",
        ] {
            entry(import);
            let error = format!("{:#}", refused(build(&test_options(&config, None)), import));
            assert!(error.contains(expected), "{import}: {error}");
            assert!(!error.contains("OUTSIDE"), "{import}: {error}");
        }
        std::fs::write(
            root.join("entry.js"),
            "import { ok } from \"./alias/ok.js\";\n\
             export default { fetch() { return new Response(String(ok)); } };\n",
        )
        .unwrap();
        build(&test_options(&config, None)).expect("an in-tree link still bundles");
    }

    /// A monorepo app whose packages are hoisted above its config bundles
    /// once the operator names the repository as a read root, and only then.
    #[test]
    fn read_root_admits_hoisted_node_modules() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        let tree = tempfile::tempdir().unwrap();
        let (repo, outside) = (tree.path().join("repo"), tree.path().join("outside"));
        let app = repo.join("apps/web");
        std::fs::create_dir_all(&app).unwrap();
        std::fs::create_dir_all(repo.join("node_modules/hoisted")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(
            repo.join("node_modules/hoisted/index.js"),
            "export const greeting = 'HOISTED';\n",
        )
        .unwrap();
        std::fs::write(outside.join("secret.js"), "export default 'OUTSIDE';\n").unwrap();
        std::fs::write(
            app.join("wrangler.json"),
            r#"{"name": "mono", "main": "entry.js"}"#,
        )
        .unwrap();
        let config = app.join("wrangler.json");
        std::fs::write(
            app.join("entry.js"),
            "import { greeting } from \"hoisted\";\n\
             export default { fetch() { return new Response(greeting); } };\n",
        )
        .unwrap();
        let widened = |config: &Path| Options {
            read_roots: vec![repo.clone()],
            ..test_options(config, None)
        };
        refused(
            build(&test_options(&config, None)),
            "hoisted without a read root",
        );
        let built = build(&widened(&config)).expect("the read root admits the hoisted package");
        assert!(built
            .modules
            .iter()
            .any(|(_, bytes)| String::from_utf8_lossy(bytes).contains("HOISTED")));
        // The read root widens nothing beyond itself.
        std::fs::write(
            app.join("entry.js"),
            "import x from \"../../../outside/secret.js\";\n\
             export default { fetch() { return new Response(x); } };\n",
        )
        .unwrap();
        let error = format!(
            "{:#}",
            refused(build(&widened(&config)), "outside the read root")
        );
        assert!(!error.contains("OUTSIDE"), "{error}");
    }

    /// The reads the metafile never lists stay inside too: an input's
    /// `sourceMappingURL`, a `tsconfig.json` `extends` chain, and a linked
    /// file that fails to parse, whose line esbuild's error would quote.
    /// None of the outside markers may reach the bundle, the map, or the
    /// error.
    #[test]
    fn confined_esbuild_reads_nothing_outside_the_project() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        if !esbuild_confined() {
            crate::diagnostic!("skipping: this kernel offers no Landlock");
            return;
        }
        let tree = tempfile::tempdir().unwrap();
        let (root, outside) = (tree.path().join("project"), tree.path().join("outside"));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(
            outside.join("evil.map"),
            r#"{"version":3,"sources":["x.js"],"sourcesContent":["OUTSIDE-MAP"],"mappings":"AAAA"}"#,
        )
        .unwrap();
        std::fs::write(
            outside.join("base.json"),
            r#"{"compilerOptions": {"jsxFactory": "OUTSIDE_FACTORY"}}"#,
        )
        .unwrap();
        std::fs::write(
            outside.join("broken.js"),
            "let x = 1;\nmore OUTSIDE-LINE here\n",
        )
        .unwrap();
        let config = root.join("wrangler.json");
        let leaked = |main: &str, marker: &str| {
            std::fs::write(
                &config,
                format!(r#"{{"name": "confine", "main": {main:?}}}"#),
            )
            .unwrap();
            match build(&test_options(&config, Some(tree.path().join("out.map")))) {
                Ok(built) => {
                    built
                        .modules
                        .iter()
                        .any(|(_, bytes)| String::from_utf8_lossy(bytes).contains(marker))
                        || built
                            .sourcemap
                            .as_ref()
                            .is_some_and(|map| String::from_utf8_lossy(map).contains(marker))
                }
                Err(error) => format!("{error:#}").contains(marker),
            }
        };
        std::fs::write(
            root.join("map.js"),
            "export default { fetch() { return new Response('ok'); } };\n\
             //# sourceMappingURL=../outside/evil.map\n",
        )
        .unwrap();
        assert!(!leaked("map.js", "OUTSIDE-MAP"), "an outside input map");
        std::fs::write(
            root.join("tsconfig.json"),
            r#"{"extends": "../outside/base.json"}"#,
        )
        .unwrap();
        std::fs::write(
            root.join("view.jsx"),
            "export default { fetch() { return new Response(String(<b />)); } };\n",
        )
        .unwrap();
        assert!(
            !leaked("view.jsx", "OUTSIDE_FACTORY"),
            "an outside tsconfig"
        );
        std::fs::remove_file(root.join("tsconfig.json")).unwrap();
        std::os::unix::fs::symlink(outside.join("broken.js"), root.join("broken.js")).unwrap();
        std::fs::write(
            root.join("parse.js"),
            "import \"./broken.js\";\nexport default { fetch() { return new Response('ok'); } };\n",
        )
        .unwrap();
        assert!(
            !leaked("parse.js", "OUTSIDE-LINE"),
            "an outside parse error"
        );
    }

    #[test]
    fn entry_through_a_link_outside_the_project_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("entry.js"), "OUTSIDE\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "sub/entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let error = refused(
            build(&test_options(&project.path().join("wrangler.json"), None)),
            "an entry outside the project must be refused, not deployed",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `main`") && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
        // The bundled path is refused the same way, before esbuild ever runs.
        std::fs::write(
            project.path().join("bundled.json"),
            r#"{"name": "linktest", "main": "sub/entry.js"}"#,
        )
        .unwrap();
        let error = refused(
            build(&test_options(&project.path().join("bundled.json"), None)),
            "a bundled entry outside the project must be refused without esbuild",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `main`") && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
    }

    #[test]
    fn entry_through_an_in_tree_link_still_deploys() {
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        std::fs::write(project.path().join("real/entry.js"), "INSIDE\n").unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "sub/entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        assert_eq!(
            built.modules,
            vec![("index.js".to_string(), b"INSIDE\n".to_vec())]
        );
    }

    #[test]
    fn unbundled_wasm_outside_the_project_is_not_collected() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("entry.js"), "OUTSIDE\n").unwrap();
        std::fs::write(outside.path().join("extra.wasm"), "OUTSIDE-WASM").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "sub/entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let error = refused(
            build(&test_options(&project.path().join("wrangler.json"), None)),
            "wasm beside an outside entry must be refused with it",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `main`") && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
    }

    #[test]
    fn unbundled_wasm_through_an_in_tree_link_is_collected() {
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        std::fs::write(project.path().join("real/entry.js"), "INSIDE\n").unwrap();
        std::fs::write(project.path().join("real/extra.wasm"), "INSIDE-WASM").unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "sub/entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        assert_eq!(
            built.modules,
            vec![
                ("index.js".to_string(), b"INSIDE\n".to_vec()),
                ("extra.wasm".to_string(), b"INSIDE-WASM".to_vec()),
            ]
        );
    }

    #[test]
    fn asset_directory_through_a_link_outside_the_project_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir(outside.path().join("assets")).unwrap();
        std::fs::write(outside.path().join("assets/index.html"), "OUTSIDE\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "assets": {"directory": "sub/assets"}}"#,
        )
        .unwrap();
        let error = refused(
            build(&test_options(&project.path().join("wrangler.json"), None)),
            "assets outside the project must be refused, not published",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `assets.directory`")
                && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
    }

    #[test]
    fn asset_directory_through_an_in_tree_link_still_deploys() {
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        std::fs::create_dir(project.path().join("real/assets")).unwrap();
        std::fs::write(project.path().join("real/assets/index.html"), "INSIDE\n").unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "assets": {"directory": "sub/assets"}}"#,
        )
        .unwrap();
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        let assets = built.assets.expect("an asset project builds assets");
        assert_eq!(assets.file_count, 1);
        assert_eq!(
            assets.blobs.values().collect::<Vec<_>>(),
            vec![&b"INSIDE\n".to_vec()]
        );
    }

    #[test]
    fn d1_migrations_dir_outside_the_project_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir(outside.path().join("mig")).unwrap();
        std::fs::write(outside.path().join("mig/0001_init.sql"), "OUTSIDE\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "dbtest", "d1_databases": [{"database_name": "db", "migrations_dir": "sub/mig"}]}"#,
        )
        .unwrap();
        let error = refused(
            read_d1_project(Some(project.path().join("wrangler.json"))),
            "a migrations dir outside the project must be refused",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("`migrations_dir`") && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
    }

    #[test]
    fn d1_migrations_dir_through_an_in_tree_link_is_accepted() {
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        std::fs::write(project.path().join("real/0001_init.sql"), "INSIDE\n").unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "dbtest", "d1_databases": [{"database_name": "db", "migrations_dir": "sub"}]}"#,
        )
        .unwrap();
        let parsed = read_d1_project(Some(project.path().join("wrangler.json"))).unwrap();
        assert_eq!(parsed.databases.len(), 1);
        let canonical_root = project.path().canonicalize().unwrap();
        assert!(
            parsed.databases[0]
                .migrations_dir
                .starts_with(&canonical_root),
            "the migrations dir must resolve inside the project: {}",
            parsed.databases[0].migrations_dir.display()
        );
    }

    #[test]
    fn config_through_a_link_outside_the_project_is_refused() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(
            outside.path().join("other.json"),
            r#"{"name": "outside", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        std::fs::write(outside.path().join("entry.js"), "OUTSIDE\n").unwrap();
        symlink_for_test(
            &outside.path().join("other.json"),
            &project.path().join("wrangler.json"),
        );
        let error = refused(
            build(&test_options(&project.path().join("wrangler.json"), None)),
            "a config linked outside the project must be refused",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("project config") && message.contains("escapes the project"),
            "the refusal must name the config: {message}"
        );
        // The directory form finds the same linked file and refuses it too.
        let error = refused(
            build(&test_options(project.path(), None)),
            "a linked config found by directory must be refused",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("project config") && message.contains("escapes the project"),
            "the refusal must name the config: {message}"
        );
    }

    #[test]
    fn container_image_outside_the_project_is_refused_before_the_engine() {
        // The wired path: a config whose image escapes must fail naming the
        // key, without any engine on PATH (no `CELLO_DOCKER` is set here).
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("Dockerfile"), "FROM scratch\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("sub"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "entry.js", "no_bundle": true,
                "durable_objects": {"bindings": [{"name": "C", "class_name": "Worker"}]},
                "migrations": [{"tag": "v1", "new_sqlite_classes": ["Worker"]}],
                "containers": [{"class_name": "Worker", "image": "sub/Dockerfile"}]}"#,
        )
        .unwrap();
        std::fs::write(project.path().join("entry.js"), "INSIDE\n").unwrap();
        let error = refused(
            build(&test_options(&project.path().join("wrangler.json"), None)),
            "a container image outside the project must be refused",
        );
        let message = format!("{error:?}");
        assert!(
            message.contains("config `containers[0].image`")
                && message.contains("escapes the project"),
            "the refusal must name the config key: {message}"
        );
    }

    #[test]
    fn bundled_entry_through_an_in_tree_link_still_bundles() {
        if !esbuild_available() {
            crate::diagnostic!("skipping: esbuild not on PATH");
            return;
        }
        let project = tempfile::tempdir().unwrap();
        std::fs::create_dir(project.path().join("real")).unwrap();
        write_bundle_fixture(&project.path().join("real"));
        // The fixture's config names the bare entry; the project config
        // reaches it through the link.
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "maptest", "main": "sub/entry.js"}"#,
        )
        .unwrap();
        symlink_for_test(Path::new("real"), &project.path().join("sub"));
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        assert_eq!(built.modules.len(), 1);
        assert_eq!(built.modules[0].0, "index.js");
        assert!(
            built.modules[0].1.windows(2).any(|w| w == b"42"),
            "the bundle must contain the bundled dependency"
        );
    }

    #[test]
    fn unbundled_wasm_does_not_follow_nested_links() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("evil.wasm"), "OUTSIDE-WASM").unwrap();
        std::fs::write(project.path().join("entry.js"), "INSIDE\n").unwrap();
        symlink_for_test(outside.path(), &project.path().join("nested"));
        std::fs::write(
            project.path().join("wrangler.json"),
            r#"{"name": "linktest", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        assert_eq!(
            built.modules,
            vec![("index.js".to_string(), b"INSIDE\n".to_vec())]
        );
    }

    #[test]
    fn config_through_an_in_tree_link_still_deploys() {
        let project = tempfile::tempdir().unwrap();
        std::fs::write(
            project.path().join("real.json"),
            r#"{"name": "linktest", "main": "entry.js", "no_bundle": true}"#,
        )
        .unwrap();
        std::fs::write(project.path().join("entry.js"), "INSIDE\n").unwrap();
        symlink_for_test(
            Path::new("real.json"),
            &project.path().join("wrangler.json"),
        );
        let built = build(&test_options(&project.path().join("wrangler.json"), None)).unwrap();
        assert_eq!(built.script_name, "linktest");
        assert_eq!(
            built.modules,
            vec![("index.js".to_string(), b"INSIDE\n".to_vec())]
        );
    }

    #[test]
    fn sourcemap_asset_only_project_writes_nothing() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("wrangler.json"),
            r#"{"name": "maptest", "assets": {"directory": "public"}}"#,
        )
        .unwrap();
        std::fs::create_dir(root.path().join("public")).unwrap();
        std::fs::write(root.path().join("public/index.html"), "<!doctype html>\n").unwrap();
        let map_path = root.path().join("worker.js.map");
        let options = test_options(&root.path().join("wrangler.json"), Some(map_path.clone()));
        let built = build(&options).unwrap();
        assert!(built.modules.is_empty());
        assert_eq!(built.sourcemap, None);
        write_sourcemap(&options, &built).unwrap();
        assert!(!map_path.exists());
    }
}
