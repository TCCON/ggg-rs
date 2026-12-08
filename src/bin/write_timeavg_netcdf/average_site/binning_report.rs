use std::{io::BufWriter, io::Write, path::Path};

use error_stack::ResultExt;
use fortformat::{
    format_specs::{IntBase, RealFmt},
    FortField, FortFormat,
};
use ggg_rs::{units::ratio::serialize_in, utils};
use indexmap::IndexMap;
use uom::si::f32::Ratio;
use uom::si::ratio::ratio;

use crate::{
    average_site::assign_l2_time_bins::TimeBins,
    data_structures::{Level2Data, TimeAvgData},
    CliError,
};

pub(super) fn write_bin_report(
    report_file: &Path,
    l2_file: &Path,
    l2_data: &Level2Data,
    time_avg_data: &TimeAvgData,
    bin_to_filtered_index_map: &TimeBins,
    filtered_to_orig_index_map: &IndexMap<usize, usize>,
) -> error_stack::Result<(), CliError> {
    let mut writer = init_report_file(report_file, l2_file)?;
    iter_report_rows(
        &mut writer,
        l2_data,
        time_avg_data,
        bin_to_filtered_index_map,
        filtered_to_orig_index_map,
    )?;
    Ok(())
}

#[derive(Debug, serde::Serialize)]
struct BinReportRow {
    obs_id: i64,
    #[serde(serialize_with = "serialize_in::<ratio, _, _, _>")]
    binned_column_mixing: Ratio,
    #[serde(serialize_with = "serialize_in::<ratio, _, _, _>")]
    binned_sigma_column_mixing: Ratio,
    spectrum_index: u64,
    #[serde(serialize_with = "serialize_in::<ratio, _, _, _>")]
    original_xgas: Ratio,
    #[serde(serialize_with = "serialize_in::<ratio, _, _, _>")]
    original_xgas_error: Ratio,
}

impl BinReportRow {
    fn fields() -> &'static [&'static str] {
        &[
            "obs_id",
            "binned_column_mixing",
            "binned_sigma_column_mixing",
            "spectrum_index",
            "original_xgas",
            "original_xgas_error",
        ]
    }

    fn fort_fmt() -> FortFormat {
        FortFormat::Fixed(vec![
            FortField::Integer {
                width: 16,
                zeros: None,
                base: IntBase::Decimal,
            },
            FortField::Skip,
            FortField::Real {
                width: 20,
                precision: Some(6),
                fmt: RealFmt::E,
                scale: 1,
            },
            FortField::Skip,
            FortField::Real {
                width: 26,
                precision: Some(6),
                fmt: RealFmt::E,
                scale: 1,
            },
            FortField::Skip,
            FortField::Integer {
                width: 14,
                zeros: None,
                base: IntBase::Decimal,
            },
            FortField::Skip,
            FortField::Real {
                width: 13,
                precision: Some(6),
                fmt: RealFmt::E,
                scale: 1,
            },
            FortField::Skip,
            FortField::Real {
                width: 19,
                precision: Some(6),
                fmt: RealFmt::E,
                scale: 1,
            },
        ])
    }

    fn header_fmt() -> FortFormat {
        utils::value_to_header_fmt(Self::fort_fmt())
    }
}

fn init_report_file(
    report_file: &Path,
    l2_file: &Path,
) -> error_stack::Result<BufWriter<std::fs::File>, CliError> {
    let l2_name = l2_file
        .file_name()
        .ok_or_else(|| {
            CliError::Custom(format!("could not get base name of {}", l2_file.display()))
        })?
        .to_str()
        .ok_or_else(|| {
            CliError::Custom(format!(
                "could not convert base name of {} to UTF-8",
                l2_file.display()
            ))
        })?;

    let f = std::fs::File::create(report_file).change_context_lazy(|| {
        CliError::Context(format!(
            "error creating report file {}",
            report_file.display()
        ))
    })?;
    let mut wtr = BufWriter::new(f);
    writeln!(wtr, "4 {}", BinReportRow::fields().len()).change_context_lazy(|| {
        CliError::Context(format!(
            "error writing first header line to {}",
            report_file.display()
        ))
    })?;
    writeln!(wtr, "Level 2 file: {l2_name}").change_context_lazy(|| {
        CliError::Context(format!(
            "error writing l2 file header line of {}",
            report_file.display()
        ))
    })?;
    writeln!(wtr, "Spectrum index is 0-based").change_context_lazy(|| {
        CliError::Context(format!(
            "error writing spectrum index header line of {}",
            report_file.display()
        ))
    })?;

    let fmt = BinReportRow::header_fmt();
    let settings = fortformat::ser::SerSettings::default().align_left_str(true);
    fortformat::ser::to_writer_custom::<_, _, &str>(
        BinReportRow::fields(),
        &fmt,
        None,
        &settings,
        &mut wtr,
    )
    .change_context_lazy(|| {
        CliError::Context(format!(
            "error writing the column names header line to {}",
            report_file.display()
        ))
    })?;

    Ok(wtr)
}

fn iter_report_rows<W: std::io::Write>(
    mut f: W,
    l2_data: &Level2Data,
    time_avg_data: &TimeAvgData,
    bin_to_index_map: &TimeBins,
    filtered_to_orig_index_map: &IndexMap<usize, usize>,
) -> error_stack::Result<(), CliError> {
    let fmt = BinReportRow::fort_fmt();
    for (i_timeavg, solar_time) in time_avg_data.solar_time_bin.iter().enumerate() {
        let l2_inds = bin_to_index_map
            .get(solar_time)
            .expect("all bin solar times must be in the bin to index map");
        for i_level2 in l2_inds {
            let i_level2_in_file = filtered_to_orig_index_map
                .get(i_level2)
                .expect("all filtered indices must be in the map back to original indices");
            let obs_id = time_avg_data.obs_id[i_timeavg];

            // Since the `l2_data` is the filtered data, we need to index with the filtered
            // indices, but write the original ones to the report so it's possible to
            // trace them back to the L2 file.
            let row = BinReportRow {
                obs_id,
                binned_column_mixing: time_avg_data.column_mixing[i_timeavg],
                binned_sigma_column_mixing: time_avg_data.sigma_column_mixing[i_timeavg],
                spectrum_index: *i_level2_in_file as u64,
                original_xgas: l2_data.xgas[*i_level2],
                original_xgas_error: l2_data.xgas_error[*i_level2],
            };
            fortformat::ser::to_writer_with_fields(row, &fmt, BinReportRow::fields(), &mut f)
                .change_context_lazy(|| {
                    CliError::Context(format!("error writing report line for obs_id = {obs_id}"))
                })?;
        }
    }
    Ok(())
}
