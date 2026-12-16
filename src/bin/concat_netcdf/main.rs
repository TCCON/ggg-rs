use std::{
    collections::HashSet,
    fmt::Write,
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::Parser;
use clap_verbosity_flag::{InfoLevel, Verbosity};
use error_stack::ResultExt;
use ggg_rs::{
    logging::init_logging,
    nc_utils::convert_attr_to_string,
    utils::{datestr_from_file, site_id_from_filename},
};
use itertools::Itertools;

use crate::error::GggConcatError;

mod error;
mod setup;

fn main() -> ExitCode {
    let clargs = Cli::parse();
    init_logging(clargs.verbosity.log_level_filter());
    if let Err(e) = main_inner(clargs) {
        eprintln!("ERROR: {e:?}");
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn main_inner(clargs: Cli) -> error_stack::Result<(), GggConcatError> {
    let mut concatenator = setup::setup_concat();
    let output_file = get_out_name(&clargs)?;
    let input_files = clargs.cmd.get_files().change_context_lazy(|| {
        GggConcatError::context("Error occurred while inferring the output file name")
    })?;
    concatenator
        .concat(&input_files, &output_file)
        .map_err(|e| e.to_error_stack())
        .change_context_lazy(|| GggConcatError::context("Error occurred during concatenation"))?;

    let mut ds = netcdf::append(&output_file).change_context_lazy(|| {
        GggConcatError::Context(format!(
            "error opening the output file ({}) to update global attributes",
            output_file.display()
        ))
    })?;
    set_global_attrs(&mut ds, &input_files).change_context_lazy(|| {
        GggConcatError::Context(format!(
            "error updating global attributes in {}",
            output_file.display()
        ))
    })?;
    Ok(())
}

fn get_out_name(clargs: &Cli) -> error_stack::Result<PathBuf, GggConcatError> {
    if clargs.explicit_out_file && clargs.out.is_dir() {
        return Err(GggConcatError::use_error(
            "--out must not be a directory if --explicit-out-file is set",
        ))?;
    }

    if clargs.explicit_out_file {
        return Ok(clargs.out.to_path_buf());
    }

    let input_files = clargs
        .cmd
        .clone() // should be able to make this iterate w/o cloning, but doesn't seem worth it
        .get_files()
        .change_context_lazy(|| {
            GggConcatError::context("error getting input files to infer the output name")
        })?;
    let start_date = input_files
        .iter()
        .map(|p| datestr_from_file(p, false))
        .process_results(|iter| iter.min())
        .change_context_lazy(|| {
            GggConcatError::context("error getting start dates from input file names")
        })?
        .ok_or_else(|| GggConcatError::context("could not infer output name - no input files"))?;
    let end_date = input_files
        .iter()
        .map(|p| datestr_from_file(p, true))
        .process_results(|iter| iter.max())
        .change_context_lazy(|| {
            GggConcatError::context("error getting end dates from input file names")
        })?
        .ok_or_else(|| GggConcatError::context("could not infer output name - no input files"))?;
    let site_id = get_site_id(&input_files)?;
    let ext = get_extenstion(&input_files).change_context_lazy(|| {
        GggConcatError::context("error inferring extension from input files")
    })?;

    Ok(clargs
        .out
        .join(format!("{site_id}{start_date}_{end_date}.{ext}")))
}

fn get_site_id<P: AsRef<Path>>(input_files: &[P]) -> error_stack::Result<String, GggConcatError> {
    let mut sids = HashSet::new();
    for f in input_files {
        let this_sid = site_id_from_filename(f.as_ref()).change_context_lazy(|| {
            GggConcatError::Context(format!(
                "error getting site ID from {}",
                f.as_ref().display()
            ))
        })?;
        sids.insert(this_sid);
    }

    if sids.len() > 1 {
        let site_ids = sids.iter().join(", ");
        return Err(GggConcatError::Context(format!(
            "could not infer site ID; multiple IDs found: {site_ids}"
        )))?;
    }
    Ok(sids
        .into_iter()
        .next()
        .ok_or_else(|| GggConcatError::context("could not infer site ID, no input files"))?)
}

fn get_extenstion<P: AsRef<Path>>(
    input_files: &[P],
) -> error_stack::Result<String, GggConcatError> {
    let mut exts = HashSet::new();
    for f in input_files {
        let this_name = f
            .as_ref()
            .file_name()
            .ok_or_else(|| {
                GggConcatError::Context(format!("could not get name of {}", f.as_ref().display()))
            })?
            .to_string_lossy();
        let this_ext = this_name
            .split_once('.')
            .map(|(_, ext)| ext.to_string())
            .ok_or_else(|| {
                GggConcatError::Context(format!(
                    "could not find a period in name of {}",
                    f.as_ref().display()
                ))
            })?;
        exts.insert(this_ext);
    }

    if exts.len() > 1 {
        let exts = exts.iter().join(", ");
        return Err(GggConcatError::Context(format!(
            "could not infer extension; multiple extensions found: {exts}"
        )))?;
    }
    Ok(exts
        .into_iter()
        .next()
        .ok_or_else(|| GggConcatError::context("could not infer extension, no input files"))?)
}

fn set_global_attrs<P: AsRef<Path>>(
    ds: &mut netcdf::FileMut,
    input_files: &[P],
) -> error_stack::Result<(), GggConcatError> {
    let now = chrono::Utc::now().format("%a %b %d %H:%M:%S (%Z)");

    // History first
    let mut hist = match ds.attribute("history") {
        Some(attr) => {
            let val = attr.value().change_context_lazy(|| {
                GggConcatError::context("error getting original history attribute value")
            })?;
            convert_attr_to_string(val).change_context_lazy(|| {
                GggConcatError::context("error converting 'history' value to a string")
            })?
        }
        None => "".to_string(),
    };
    if !hist.is_empty() {
        hist.push('\n');
    }

    let prev_files = input_files
        .iter()
        .map(|f| {
            f.as_ref()
                .file_name()
                .map(|n| n.to_str())
                .flatten()
                .unwrap_or("[COULD NOT GET NAME]")
        })
        .join(", ");
    write!(
        &mut hist,
        "{} netCDF files concatenated ({}) at {now}",
        input_files.len(),
        prev_files
    )
    .expect("writing to a string should succeed");
    ds.add_attribute("history", hist)
        .change_context_lazy(|| GggConcatError::context("error writing new history attribute"))?;

    // Then file creation
    let mut creation = match ds.attribute("file_creation") {
        Some(attr) => {
            let val = attr.value().change_context_lazy(|| {
                GggConcatError::context("error getting original history attribute value")
            })?;
            convert_attr_to_string(val).change_context_lazy(|| {
                GggConcatError::context("error converting 'history' value to a string")
            })?
        }
        None => "".to_string(),
    };
    if !creation.is_empty() {
        creation.push_str("; and the concat_netcdf program");
    } else {
        creation.push_str("Created with the concat_netcdf program");
    }
    ds.add_attribute("file_creation", creation)
        .change_context_lazy(|| {
            GggConcatError::context("error writing the new file_creation attribute")
        })?;
    Ok(())
}

#[derive(Debug, clap::Parser)]
struct Cli {
    /// Output location, see --explicit-out-file for more information
    #[clap(long, default_value = ".")]
    out: PathBuf,

    /// Use this flag to change the meaning of --out. By default,
    /// --out specifies a directory in which to place the concatenated
    /// file. With this flag, --out must include the desired output
    /// file name.
    #[clap(short = 'e', long)]
    explicit_out_file: bool,

    #[clap(subcommand)]
    cmd: InputChoice,

    #[command(flatten)]
    verbosity: Verbosity<InfoLevel>,
}

#[derive(Debug, Clone, clap::Subcommand)]
enum InputChoice {
    /// List specific files to concatenate on the command line
    Files(FilesCli),

    /// Specify a directory containing netCDF files to concatenate.
    Site(SiteCli),
}

impl InputChoice {
    fn get_files(self) -> std::io::Result<Vec<PathBuf>> {
        match self {
            InputChoice::Files(files_cli) => Ok(files_cli.files),
            InputChoice::Site(site_cli) => site_cli.get_files(),
        }
    }
}

/// Concatenate specific files.
#[derive(Debug, Clone, clap::Args)]
struct FilesCli {
    /// The files to concatenate, as individual arguments.
    files: Vec<PathBuf>,
}

/// Concatenate all files in a directory, optionally with a given
/// prefix.
#[derive(Debug, Clone, clap::Args)]
struct SiteCli {
    /// If given, only concatenate input files starting with this string
    /// in their name.
    #[clap(long, default_value = "")]
    prefix: String,

    /// Set the suffix/file extension to search for.
    #[clap(long, default_value = ".nc")]
    suffix: String,

    /// The directory from which to take the input files.
    path: PathBuf,
}

impl SiteCli {
    fn get_files(&self) -> std::io::Result<Vec<PathBuf>> {
        if !self.path.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                format!("Given input path is not a directory"),
            ));
        }

        let matches = glob::glob(&format!(
            "{}/{}*{}",
            self.path.display(),
            self.prefix,
            self.suffix
        ))
        .map_err(|e| std::io::Error::other(format!("Error globbing for input files: {e}")))?;

        let mut files = vec![];
        for entry in matches {
            let entry = entry.map_err(|e| {
                std::io::Error::other(format!("Error globbing for input files: {e}"))
            })?;
            files.push(entry);
        }

        Ok(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ggg_rs::{nc_utils::get_string_attr, test_utils};

    #[test]
    fn test_infer_name() {
        test_utils::init_test_logging(None);
        let input_files = vec![
            PathBuf::from("pa20040721_20040721.private.nc"),
            PathBuf::from("pa20041222_20041222.private.nc"),
        ];

        let cli = Cli {
            out: PathBuf::from(""),
            explicit_out_file: false,
            cmd: InputChoice::Files(FilesCli { files: input_files }),
            verbosity: Verbosity::new(0, 0),
        };

        let output_file = get_out_name(&cli).unwrap();
        let expected_file = PathBuf::from("pa20040721_20041222.private.nc");
        assert_eq!(expected_file, output_file);
    }

    #[test]
    fn test_concat_netcdf() {
        test_utils::init_test_logging(None);
        let input_dir = test_utils::test_data_dir()
            .join("inputs")
            .join("concat-netcdf");
        let input_files = vec![
            input_dir.join("pa20040721_20040721.private.nc"),
            input_dir.join("pa20041222_20041222.private.nc"),
        ];
        let output_file = test_utils::test_data_dir()
            .join("outputs")
            .join("concat-netcdf")
            .join("pa20040721_20041222.private.nc");
        let cli = Cli {
            out: output_file.clone(),
            explicit_out_file: true,
            cmd: InputChoice::Files(FilesCli { files: input_files }),
            verbosity: Verbosity::new(0, 0),
        };
        main_inner(cli).unwrap();

        let expected_file = test_utils::test_data_dir()
            .join("expected")
            .join("concat-netcdf")
            .join("pa20040721_20041222.private.nc");
        let files_match = nccompare::compare_files(
            &expected_file,
            &output_file,
            nccompare::DetailLevel::Medium,
            &nccompare::CompElements::default(),
            false,
            false,
            &["history", "file_creation"],
            &[],
            &[],
        )
        .unwrap();
        assert!(
            files_match,
            "{} differs from {}",
            output_file.display(),
            expected_file.display()
        );

        // Check the history and file creation attributes, which aren't exact.
        // NB: file_creation might become exact in the future.
        let ds = netcdf::open(&output_file).unwrap();
        let hist = get_string_attr(&ds, "history").unwrap();
        let creation = get_string_attr(&ds, "file_creation").unwrap();
        assert!(
            hist.contains("2 netCDF files concatenated (pa20040721_20040721.private.nc, pa20041222_20041222.private.nc) at"),
            "history attribute does not contain the expected text"
        );
        assert!(
            creation.contains("; and the concat_netcdf program"),
            "file_creation attribute does not contain the expected pattern"
        );
    }

    #[test]
    fn test_concat_netcdf_variable_char_dims() {
        test_utils::init_test_logging(None);
        let input_dir = test_utils::test_data_dir()
            .join("inputs")
            .join("concat-netcdf");
        let input_files = vec![
            input_dir.join("xx20260201_20260331.private.qc.nc"),
            input_dir.join("xx20260402_20260530.private.qc.nc"),
        ];
        let output_file = test_utils::test_data_dir()
            .join("outputs")
            .join("concat-netcdf")
            .join("xx20260201_20260530.private.qc.nc");
        let cli = Cli {
            out: output_file.clone(),
            explicit_out_file: true,
            cmd: InputChoice::Files(FilesCli { files: input_files }),
            verbosity: Verbosity::new(0, 0),
        };
        main_inner(cli).unwrap();

        let expected_file = test_utils::test_data_dir()
            .join("expected")
            .join("concat-netcdf")
            .join("xx20260201_20260530.private.qc.nc");
        let files_match = nccompare::compare_files(
            &expected_file,
            &output_file,
            nccompare::DetailLevel::Medium,
            &nccompare::CompElements::default(),
            false,
            false,
            &["history", "file_creation"],
            &[],
            &[],
        )
        .unwrap();
        assert!(
            files_match,
            "{} differs from {}",
            output_file.display(),
            expected_file.display()
        );
    }
}
