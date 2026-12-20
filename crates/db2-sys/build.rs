//! Generates bindings from the headers shipped with Db2. Nothing IBM-owned is
//! checked into this repository.

use std::env;
use std::error::Error;
use std::path::{Path, PathBuf};

/// Where the official Db2 container image installs the product.
const DEFAULT_DB2_HOME: &str = "/opt/ibm/db2/V12.1";

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=wrapper.h");
    println!("cargo:rerun-if-env-changed=DB2_HOME");

    let db2_home = env::var("DB2_HOME").unwrap_or_else(|_| DEFAULT_DB2_HOME.to_string());
    let include = Path::new(&db2_home).join("include");
    assert!(
        include.join("db2ApiDf.h").exists(),
        "db2ApiDf.h not found in {}; set DB2_HOME to a Db2 install, build with \
         docker/Dockerfile.db2json, or type-check with scripts/check-db2.sh",
        include.display()
    );

    println!("cargo:rustc-link-search=native={db2_home}/lib64");
    println!("cargo:rustc-link-lib=dylib=db2");

    let bindings = bindgen::Builder::default()
        .header("wrapper.h")
        .clang_arg(format!("-I{}", include.display()))
        .allowlist_function("db2ReadLog")
        .allowlist_function(
            "SQL(AllocHandle|FreeHandle|SetEnvAttr|DriverConnect|Disconnect|EndTran|ExecDirect|NumResultCols|Fetch|GetData|GetDiagRec)",
        )
        .allowlist_type("db2ReadLog(Struct|InfoStruct|FilterData|FilterDataOff)")
        .allowlist_type("db2LRI")
        .allowlist_type("sqlca")
        .allowlist_var("DB2READLOG_.*")
        .allowlist_var("SQLU_RLOG_.*")
        .allowlist_var("db2Version.*")
        .allowlist_var("SQL_(HANDLE_(ENV|DBC|STMT)|NTS|SUCCESS|SUCCESS_WITH_INFO|NO_DATA|NULL_DATA|C_CHAR|DRIVER_NOPROMPT|ROLLBACK)")
        .derive_default(true)
        .generate()?;

    let out = PathBuf::from(env::var("OUT_DIR")?);
    bindings.write_to_file(out.join("bindings.rs"))?;
    Ok(())
}
