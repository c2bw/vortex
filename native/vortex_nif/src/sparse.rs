//! Decodes the lists of a sparse column once, before they are copied into place.
//!
//! `vortex-sparse` expands fixed-size lists, and so UUIDs, by slicing the elements of each stored
//! row. When the elements are still encoded, every slice can cost as much as the whole column: a
//! nullable column of 40,000 UUIDs with long runs took 10 seconds.

use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::{Constant, FixedSizeList, FixedSizeListArray};
use vortex::array::kernel::ExecuteParentKernel;
use vortex::array::optimizer::kernels::ArrayKernelsExt;
use vortex::array::{
    AnyCanonical, ArrayRef, ArrayVTable, ArrayView, Canonical, ExecutionCtx, IntoArray,
};
use vortex::encodings::sparse::{Sparse, SparseExt};
use vortex::error::VortexResult;
use vortex::session::VortexSession;

#[derive(Debug)]
struct DecodeElements;

impl ExecuteParentKernel<FixedSizeList> for DecodeElements {
    type Parent = Sparse;

    /// Returns the same sparse array over decoded elements, or `None` if there is nothing to
    /// decode, so that execution goes on as usual.
    fn execute_parent(
        &self,
        lists: ArrayView<'_, FixedSizeList>,
        parent: ArrayView<'_, Sparse>,
        _child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let elements = lists.elements();
        // Slices of a constant are free, and decoding it could take much memory.
        if elements.is::<AnyCanonical>() || elements.is::<Constant>() {
            return Ok(None);
        }
        let elements = elements.clone().execute::<Canonical>(ctx)?.into_array();
        let lists = FixedSizeListArray::try_new(
            elements,
            lists.list_size(),
            lists.validity()?,
            lists.len(),
        )?;
        let patches = parent.patches().map_values(|_| Ok(lists.into_array()))?;
        let array = Sparse::try_new_from_patches(patches, parent.fill_scalar().clone())?;
        Ok(Some(array.into_array()))
    }
}

pub fn initialize(session: &VortexSession) {
    session
        .kernels()
        .register_execute_parent_kernel(Sparse.id(), FixedSizeList, DecodeElements);
}

#[cfg(test)]
mod tests {
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::{DictArray, PrimitiveArray};
    use vortex::array::validity::Validity;
    use vortex::buffer::buffer;
    use vortex::scalar::Scalar;

    use super::*;

    fn sparse(elements: ArrayRef, ctx: &mut ExecutionCtx) -> ArrayRef {
        let validity = Validity::from_iter([true, false, true]);
        let lists = FixedSizeListArray::try_new(elements, 2, validity, 3).unwrap();
        let fill = Scalar::null(lists.dtype().clone());
        let indices = buffer![1u32, 3, 4].into_array();
        Sparse::try_new(indices, lists.into_array(), 6, fill, ctx)
            .unwrap()
            .into_array()
    }

    #[test]
    fn elements_are_decoded_once_and_rows_stay() {
        let session = crate::engine::session();
        let mut ctx = session.create_execution_ctx();
        let codes = buffer![0u8, 1, 1, 1, 1, 0].into_array();
        let dict = DictArray::try_new(codes, buffer![7u8, 9].into_array()).unwrap();
        let plain = PrimitiveArray::from_iter([7u8, 9, 9, 9, 9, 7]).into_array();
        let encoded = sparse(dict.into_array(), &mut ctx);
        let expected = sparse(plain, &mut ctx);

        for range in [0..6, 1..6, 2..5, 3..4, 4..6] {
            let encoded = encoded.slice(range.clone()).unwrap();
            let expected = expected.slice(range.clone()).unwrap();
            for row in 0..range.len() {
                assert_eq!(
                    encoded.execute_scalar(row, &mut ctx).unwrap(),
                    expected.execute_scalar(row, &mut ctx).unwrap(),
                );
            }
            let decoded = encoded.execute::<Canonical>(&mut ctx).unwrap().into_array();
            for row in 0..range.len() {
                assert_eq!(
                    decoded.execute_scalar(row, &mut ctx).unwrap(),
                    expected.execute_scalar(row, &mut ctx).unwrap(),
                );
            }
        }

        // The kernel applies once: its result has nothing left to decode.
        let parent = encoded.as_opt::<Sparse>().unwrap();
        let patches = parent.patches();
        let lists = patches.values().as_opt::<FixedSizeList>().unwrap();
        let once = DecodeElements
            .execute_parent(lists, parent, 1, &mut ctx)
            .unwrap()
            .unwrap();
        let parent = once.as_opt::<Sparse>().unwrap();
        let patches = parent.patches();
        let lists = patches.values().as_opt::<FixedSizeList>().unwrap();
        let twice = DecodeElements.execute_parent(lists, parent, 1, &mut ctx);
        assert!(twice.unwrap().is_none());
    }
}
