use std::{borrow::Cow, fmt::Display};

use ncdfcat_lib::{
    attributes::{AttrMergeFirst, AttrMergeLast, AttrMergeStrat},
    data_editors::{DataEditor, EditorInfo},
    dimensions::{DimMergeConcat, DimMergeGrow},
    error::ConcatError,
    utils::ItemKey,
    variables::{DimDescr, VarDimsMergeStrat},
    Concatenator,
};
use ndarray::ArrayD;

static CHAR_DIM_REGEX: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"a\d+$").expect("character dimension regex must compile")
});

pub(crate) fn setup_concat() -> Concatenator {
    let mut concatenator = Concatenator::default();

    concatenator
        .group_attribute_strategies
        .set_default_strategy(AttrMergeFirst::new_boxed());
    concatenator
        .variable_attr_strategies
        .set_default_strategy(AttrMergeLast::new_boxed());

    concatenator
        .dimension_strategies
        .add_any_group_strat("time", DimMergeConcat::new_boxed());
    concatenator
        .dimension_strategies
        .add_any_group_strat("prior_time", DimMergeConcat::new_boxed());
    concatenator
        .dimension_strategies
        .add_any_group_strat("daily_error_date", DimMergeConcat::new_boxed());
    concatenator
        .dimension_strategies
        .add_any_group_strat("specname", DimMergeGrow::new_boxed());

    // Using the CharVarDimResolver as the default ensures that any variables
    // with character dimensions like "a20", "a32", etc. are handled automatically.
    concatenator
        .variable_dim_strategies
        .set_default_strategy(CharVarDimResolver::new_boxed());

    concatenator
        .variable_attr_strategies
        .add_any_group_and_variable_strategy("units", CFUnitsResolver::new_boxed());

    concatenator.variable_data_editors.add_specific_editor(
        "prior_index",
        "/",
        PriorIndexEditor::new_boxed(),
    );

    concatenator
}

struct CFUnitsResolver;

impl CFUnitsResolver {
    fn new_boxed() -> Box<dyn AttrMergeStrat> {
        Box::new(Self)
    }
}

impl Display for CFUnitsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CFUnitsResolver")
    }
}

impl AttrMergeStrat for CFUnitsResolver {
    fn resolve_conflict(
        &self,
        curr_val: &netcdf::AttributeValue,
        new_val: netcdf::AttributeValue,
    ) -> Result<Option<netcdf::AttributeValue>, ConcatError> {
        let curr_str = ggg_rs::nc_utils::convert_attr_to_string(curr_val.to_owned())
            .map_err(|e| ConcatError::Custom(e.to_string()))?;
        let new_str = ggg_rs::nc_utils::convert_attr_to_string(new_val.clone())
            .map_err(|e| ConcatError::Custom(e.to_string()))?;

        if curr_str == new_str {
            return Ok(None);
        }

        let curr_norm_str = if curr_str == "" { "1" } else { &curr_str };
        let new_norm_str = if new_str == "" { "1" } else { &new_str };

        // If the current units matches the new units after normalizing, keep the
        // first units.
        if new_norm_str == curr_str {
            return Ok(None);
        }

        // If (somehow) the two units were the same after normalizing, update to the
        // normalized units. Since we only convert the empty string to "1" during normalization,
        // we shouldn't really get here.
        if new_norm_str == curr_norm_str {
            return Ok(Some(netcdf::AttributeValue::Str(curr_norm_str.to_string())));
        }

        Err(ConcatError::AttrConcat {
            reason: "Mixing ratio units attribute values are not equal after regularizing"
                .to_string(),
            val1: curr_val.to_owned(),
            val2: new_val.to_owned(),
        })
    }
}

/// A type that handles variable dimensions that include ones for character arrays,
/// falling back to strict equality for other variables.
struct CharVarDimResolver;

impl CharVarDimResolver {
    fn new_boxed() -> Box<dyn VarDimsMergeStrat> {
        Box::new(Self)
    }
}

impl Display for CharVarDimResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CharVarDimResolver")
    }
}

impl VarDimsMergeStrat for CharVarDimResolver {
    fn resolve_conflict(
        &self,
        curr_dims: &[DimDescr],
        new_dims: &[netcdf::Dimension<'_>],
    ) -> Result<Option<Vec<DimDescr>>, ConcatError> {
        let new_info: Vec<DimDescr> = new_dims.iter().map(|d| d.into()).collect();

        // We don't allow the number of dimensions to change.
        if curr_dims.len() != new_dims.len() {
            return Err(ConcatError::var_dim_mismatch(
                "Variable has a different number of dimensions across files.",
                curr_dims,
                new_info,
            ));
        }

        let mut updated_dims = Cow::Borrowed(curr_dims);
        for (idim, (old, new)) in curr_dims.iter().zip(new_info.into_iter()).enumerate() {
            let old_is_char_len = CHAR_DIM_REGEX.is_match(&old.name);
            let new_is_char_len = CHAR_DIM_REGEX.is_match(&new.name);

            if old_is_char_len != new_is_char_len {
                return Err(ConcatError::Custom(format!(
                    "Found a dimension that looks like it change from being a character length to not or vice versa: {} vs. {}",
                    old.name, new.name
                )));
            }

            if old_is_char_len && new_is_char_len {
                if new.length > old.length {
                    let dim_ref = updated_dims.to_mut();
                    log::debug!("Character length dimension at index {idim} updated from {old:?} to {new:?}");
                    dim_ref[idim] = new;
                } else {
                    log::debug!("Found variable with a character length dimension {old:?}, no need to update");
                }
            }
        }

        match updated_dims {
            Cow::Borrowed(_) => Ok(None),
            Cow::Owned(dims) => Ok(Some(dims)),
        }
    }
}

struct PriorIndexEditor;

impl PriorIndexEditor {
    fn new_boxed() -> Box<dyn DataEditor> {
        Box::new(Self)
    }
}

impl Display for PriorIndexEditor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PriorIndexEditor")
    }
}

impl DataEditor for PriorIndexEditor {
    fn edit_i8_array(
        &mut self,
        array: ndarray::ArrayD<i8>,
        info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<i8>, ncdfcat_lib::error::ConcatError> {
        let array = edit_prior_index(array, info)?;
        Ok(array)
    }

    fn edit_i16_array(
        &mut self,
        array: ndarray::ArrayD<i16>,
        info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<i16>, ncdfcat_lib::error::ConcatError> {
        let array = edit_prior_index(array, info)?;
        Ok(array)
    }

    fn edit_i32_array(
        &mut self,
        array: ndarray::ArrayD<i32>,
        info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<i32>, ncdfcat_lib::error::ConcatError> {
        let array = edit_prior_index(array, info)?;
        Ok(array)
    }

    fn edit_i64_array(
        &mut self,
        array: ndarray::ArrayD<i64>,
        info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<i64>, ncdfcat_lib::error::ConcatError> {
        let array = edit_prior_index(array, info)?;
        Ok(array)
    }

    fn edit_u8_array(
        &mut self,
        _array: ndarray::ArrayD<u8>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<u8>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_u16_array(
        &mut self,
        _array: ndarray::ArrayD<u16>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<u16>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_u32_array(
        &mut self,
        _array: ndarray::ArrayD<u32>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<u32>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_u64_array(
        &mut self,
        _array: ndarray::ArrayD<u64>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<u64>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_f32_array(
        &mut self,
        _array: ndarray::ArrayD<f32>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<f32>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_f64_array(
        &mut self,
        _array: ndarray::ArrayD<f64>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<f64>, ncdfcat_lib::error::ConcatError> {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn edit_char_array(
        &mut self,
        _array: ndarray::ArrayD<ncdfcat_lib::variables::NcChar>,
        _info: &ncdfcat_lib::data_editors::EditorInfo,
    ) -> Result<ndarray::ArrayD<ncdfcat_lib::variables::NcChar>, ncdfcat_lib::error::ConcatError>
    {
        unimplemented!("prior_index expected to be a signed integer")
    }

    fn new_instance(&self) -> Box<dyn DataEditor> {
        Self::new_boxed()
    }
}

fn edit_prior_index<T: num_traits::Signed + Copy + TryFrom<usize>>(
    mut array: ArrayD<T>,
    info: &EditorInfo,
) -> Result<ArrayD<T>, ConcatError> {
    let istart: T = get_prior_time_start_index(info)?.try_into().map_err(|_| {
        ConcatError::custom(format!(
            "Error converting start index to appropriate type for prior_index (possibly an overflow)"
        ))
    })?;
    array.map_inplace(|i| *i = *i + istart);
    Ok(array)
}

fn get_prior_time_start_index(info: &EditorInfo) -> Result<usize, ConcatError> {
    let prior_time_extent = info
        .curr_dim_extents
        .get_dim_extents_for_var("prior_time", &ItemKey::new("/", "prior_index"))
        .ok_or_else(|| ConcatError::custom("Expected 'prior_time' dimension"))?;
    let istart = match prior_time_extent {
        netcdf::Extent::Slice { start, stride: _ } => start,
        netcdf::Extent::SliceEnd {
            start,
            end: _,
            stride: _,
        } => start,
        netcdf::Extent::SliceCount {
            start,
            count: _,
            stride: _,
        } => start,
        netcdf::Extent::Index(i) => i,
    };
    Ok(istart)
}
