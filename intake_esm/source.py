import typing
import warnings

import dask
import fsspec
import numpy as np
import packaging.version
import pandas as pd
import pydantic
import xarray as xr
from intake.source.base import DataSource, Schema

from .cat import Aggregation, DataFormat
from .utils import OPTIONS, _set_async_flag


class ConcatenationWarning(UserWarning):
    pass


class ESMDataSourceError(Exception):
    pass


def _get_xarray_open_kwargs(data_format, xarray_open_kwargs=None, storage_options=None):
    _can_autochunk_cftime = packaging.version.Version(xr.__version__) >= packaging.version.Version(
        '2025.11.0'
    )

    xarray_open_kwargs = (xarray_open_kwargs or {}).copy()
    _default_open_kwargs = {
        'engine': 'zarr' if data_format in {'zarr', 'zarr2', 'zarr3', 'reference'} else 'netcdf4',
        'chunks': 'auto' if _can_autochunk_cftime else {},
        'backend_kwargs': {},
        'decode_timedelta': False,
    }
    xarray_open_kwargs = (
        {**_default_open_kwargs, **xarray_open_kwargs}
        if xarray_open_kwargs
        else _default_open_kwargs
    )

    # Add options to backend kwargs as we delegate all this to Zarr
    # however, don't add options if none are passed. Zarr will raise
    # if non-none options are passed for local assets
    if (
        xarray_open_kwargs['engine'] == 'zarr'
        and 'storage_options' not in xarray_open_kwargs['backend_kwargs']
        and storage_options
    ):
        xarray_open_kwargs['backend_kwargs']['storage_options'] = storage_options

    xarray_open_kwargs = _set_async_flag(data_format, xarray_open_kwargs)

    return xarray_open_kwargs


def _get_open_func(threaded: bool) -> typing.Callable:
    """Return the appropriate open function based on threading"""
    if threaded:
        return _delayed_open_ds
    else:
        return _eager_open_ds


def _eager_open_ds(*args, **kwargs):
    return _open_dataset(*args, **kwargs)


@dask.delayed
def _delayed_open_ds(*args, **kwargs):
    return _open_dataset(*args, **kwargs)


def _open_dataset(
    urlpath,
    varname,
    *,
    xarray_open_kwargs=None,
    preprocess=None,
    requested_variables=None,
    additional_attrs=None,
    expand_dims=None,
    data_format=None,
    storage_options=None,
):
    storage_options = storage_options or xarray_open_kwargs.get('backend_kwargs', {}).get(
        'storage_options', {}
    )

    # Support kerchunk datasets, setting the file object (fo) and urlpath
    if data_format == 'reference' and xarray_open_kwargs['engine'] == 'zarr':
        xarray_open_kwargs['backend_kwargs']['storage_options']['fo'] = urlpath
        xarray_open_kwargs['backend_kwargs']['consolidated'] = False
        urlpath = 'reference://'

    if xarray_open_kwargs['engine'] == 'zarr' or data_format == 'opendap':
        url = urlpath
    elif fsspec.utils.can_be_local(urlpath):
        url = fsspec.open_local(urlpath, **storage_options)
    # Support kerchunk datasets opened with the kerchunk engine
    elif xarray_open_kwargs['engine'] == 'kerchunk' and data_format == 'reference':
        url = urlpath
    else:
        # we "keep a reference" to the OpenFile so it doesn't close as soon as it is created
        openfile = fsspec.open(urlpath, **storage_options)
        url = openfile.open()

    # Handle multi-file datasets with `xr.open_mfdataset()`
    if (isinstance(url, str) and '*' in url) or isinstance(url, list):
        # How should we handle concat_dim, and other xr.open_mfdataset kwargs?
        xarray_open_kwargs.update(preprocess=preprocess)
        xarray_open_kwargs.update(parallel=True)
        # ds = xr.open_mfdataset(url, **xarray_open_kwargs)
        ds = _open_dataset_try_auto(url, xr.open_mfdataset, xarray_open_kwargs)
    else:
        # ds = xr.open_dataset(url, **xarray_open_kwargs)
        ds = _open_dataset_try_auto(url, xr.open_dataset, xarray_open_kwargs)
        if preprocess is not None:
            ds = preprocess(ds)

    if varname and isinstance(varname, str):
        varname = [varname]

    if requested_variables:
        if isinstance(requested_variables, str):
            requested_variables = [requested_variables]

        variable_intersection = set(requested_variables).intersection(set(varname))

        data_vars = variable_intersection & set(ds.data_vars)
        coord_vars = variable_intersection & set(ds.coords)

        variables = list(data_vars | coord_vars)

        scalar_variables = [v for v in ds.data_vars if len(ds[v].dims) == 0]

        ds = ds.set_coords(scalar_variables)
        ds = ds[variables]
        ds.attrs[OPTIONS['vars_key']] = variables
    elif varname:
        ds.attrs[OPTIONS['vars_key']] = varname

    ds = _expand_dims(expand_dims, ds)
    ds = _update_attrs(additional_attrs=additional_attrs, ds=ds)
    return ds


def _open_dataset_try_auto(url, func: typing.Callable, xarray_open_kwargs) -> xr.Dataset:
    """
    Try to open a dataset with chunks set to auto. If we fail because dask doesn't know how to chunk
    it, set chunks to `{}` and retry. Handles cases where datasets contain things like string variables,
    which can't be autochunked, as that's restricted to cftime arrays only.

    Attempting to autochunk, rather than always using disk chunks (`{}`) is advantageous as it is generally
    quite a lot more performant. Unfortunately, there is no straightforward way to detect which variables
    within a dataset can and can't be autochunked without opening it.
    """
    try:
        ds = func(url, **xarray_open_kwargs)
    except NotImplementedError as exc:
        if (
            xarray_open_kwargs.get('chunks') == 'auto'
            and 'Can not use auto rechunking with object dtype. We are unable to estimate the size in bytes of object data'
            in str(exc)
        ):
            xarray_open_kwargs['chunks'] = {}
            ds = func(url, **xarray_open_kwargs)
        else:
            raise exc
    return ds


def _update_attrs(*, additional_attrs, ds):
    additional_attrs = additional_attrs or {}
    if additional_attrs:
        additional_attrs = {
            f'{OPTIONS["attrs_prefix"]}:{key}': f'{value}'
            if isinstance(value, str) or not hasattr(value, '__iter__')
            else ','.join(value)
            for key, value in additional_attrs.items()
        }
    ds.attrs = {**ds.attrs, **additional_attrs}
    return ds


def _expand_dims(expand_dims, ds):
    if expand_dims:
        for variable in ds.attrs[OPTIONS['vars_key']]:
            if variable not in ds.data_vars:
                continue  # Only expand data variables, not coords
            ds[variable] = ds[variable].expand_dims(**expand_dims)

    return ds


def _match_precision_reference(vals: np.ndarray, refs: list[np.ndarray]) -> np.ndarray | None:
    """Return the unique higher-precision array equal to ``vals`` when cast to ``vals.dtype``."""
    matched: np.ndarray | None = None
    for ref in refs:
        if ref.shape != vals.shape:
            continue
        with np.errstate(over='ignore', under='ignore'):
            cast_ref = ref.astype(vals.dtype)
        if np.array_equal(np.isfinite(ref), np.isfinite(cast_ref)) and np.array_equal(
            vals, cast_ref, equal_nan=True
        ):
            if matched is not None:
                return None
            matched = ref
    return matched


def _find_dim_precision_replacements(
    indexed: list[tuple[int, xr.Dataset]], dim: str
) -> dict[int, np.ndarray]:
    """Find higher-precision coordinate arrays for datasets with lower-precision copies of ``dim``."""
    dtypes = {ds.coords[dim].dtype for _, ds in indexed}
    if not all(isinstance(dt, np.dtype) and np.issubdtype(dt, np.floating) for dt in dtypes):
        return {}
    native_dtypes = {dt.newbyteorder('=') for dt in dtypes}
    if len(native_dtypes) < 2:
        return {}
    max_dtype = np.result_type(*native_dtypes)
    if max_dtype not in native_dtypes:
        return {}

    refs: list[np.ndarray] = []
    for _, ds in indexed:
        if ds.coords[dim].dtype.newbyteorder('=') == max_dtype:
            vals = np.asarray(ds.coords[dim].values, dtype=max_dtype)
            if not any(
                vals.shape == ref.shape and np.array_equal(vals, ref, equal_nan=True)
                for ref in refs
            ):
                refs.append(vals)

    dim_replacements: dict[int, np.ndarray] = {}
    for idx, ds in indexed:
        coord = ds.coords[dim]
        native_dtype = coord.dtype.newbyteorder('=')
        if native_dtype == max_dtype:
            continue
        ref_vals = _match_precision_reference(np.asarray(coord.values, dtype=native_dtype), refs)
        if ref_vals is None:
            return {}
        dim_replacements[idx] = ref_vals

    return dim_replacements


def _harmonize_coord_precision(datasets: typing.Sequence[xr.Dataset]) -> list[xr.Dataset]:
    """Promote lower-precision floating-point dimension coordinates to matching higher-precision values.

    When multi-file datasets change a floating-point dimension coordinate's precision across files
    (e.g. ``float64`` to ``float32``), ``xarray.combine_by_coords`` treats the rounded values as
    distinct coordinates—either failing with a non-monotonic index error or duplicating points via
    an outer join. This aligns only dimension coordinates whose values are bit-for-bit equal when
    cast to the lower precision, leaving genuine grid differences and concatenation dimensions
    untouched.
    """
    dim_coords = list(dict.fromkeys(dim for ds in datasets for dim in ds.indexes))
    replacements: list[dict[str, np.ndarray]] = [{} for _ in datasets]

    for dim in dim_coords:
        indexed = [
            (idx, ds)
            for idx, ds in enumerate(datasets)
            if dim in ds.indexes and ds.coords[dim].dims == (dim,)
        ]
        if len(indexed) < 2:
            continue
        for idx, ref_vals in _find_dim_precision_replacements(indexed, dim).items():
            replacements[idx][dim] = ref_vals

    result: list[xr.Dataset] = []
    for ds, ds_repl in zip(datasets, replacements, strict=True):
        if ds_repl:
            new_coords = {
                dim: xr.Variable(ds.coords[dim].dims, ref_vals, attrs=ds.coords[dim].attrs)
                for dim, ref_vals in ds_repl.items()
            }
            ds = ds.assign_coords(new_coords)
        result.append(ds)
    return result


class ESMDataSource(DataSource):
    version = '1.0'
    container = 'xarray'
    name = 'esm_datasource'
    partition_access = True

    @pydantic.validate_call
    def __init__(
        self,
        key: pydantic.StrictStr,
        records: list[dict[str, typing.Any]],
        path_column_name: pydantic.StrictStr,
        data_format: DataFormat | None,
        format_column_name: pydantic.StrictStr | None,
        *,
        variable_column_name: pydantic.StrictStr | None = None,
        aggregations: list[Aggregation] | None = None,
        requested_variables: list[str] | None = None,
        preprocess: typing.Callable | None = None,
        storage_options: dict[str, typing.Any] | None = None,
        xarray_open_kwargs: dict[str, typing.Any] | None = None,
        xarray_combine_by_coords_kwargs: dict[str, typing.Any] | None = None,
        intake_kwargs: dict[str, typing.Any] | None = None,
        threaded: bool,
    ):
        """An intake compatible Data Source for ESM data.

        Parameters
        ----------
        key: str
            The key of the data source.
        records: list of dict
            A list of records, each of which is a dictionary
            mapping column names to values.
        path_column_name: str
            The column name of the path.
        data_format: DataFormat
            The data format of the data.
        variable_column_name: str, optional
            The column name of the variable name.
        aggregations: list of Aggregation, optional
            A list of aggregations to apply to the data.
        requested_variables: list of str, optional
            A list of variables to load.
        preprocess: callable, optional
            A preprocessing function to apply to the data.
        storage_options: dict, optional
            fsspec parameters passed to the backend file-system such as Google Cloud Storage,
            Amazon Web Service S3.
        xarray_open_kwargs: dict, optional
            Keyword arguments to pass to :py:func:`~xarray.open_dataset` function.
        xarray_combine_by_coords_kwargs: dict, optional
            Keyword arguments to pass to :py:func:`~xarray.combine_by_coords` function.
        intake_kwargs: dict, optional
            Additional keyword arguments are passed through to the :py:class:`~intake.source.base.DataSource` base class.
        threaded : bool , optional
            If True, use `dask.compute` to load datasets in parallel. If False, load datasets sequentially.
            If none, the environment variable `ITK_ESM_THREADING` will be used to determine the threading behavior,
            defaulting to True if the variable is not set.
        """

        intake_kwargs = intake_kwargs or {}
        super().__init__(**intake_kwargs)
        self.key = key
        self.storage_options = storage_options or {}
        self.preprocess = preprocess
        self.requested_variables = requested_variables or []
        self.path_column_name = path_column_name
        self.variable_column_name = variable_column_name
        self.aggregations = aggregations
        self.df = pd.DataFrame.from_records(records)
        self.xarray_open_kwargs = xarray_open_kwargs
        self.xarray_combine_by_coords_kwargs = dict(combine_attrs='drop_conflicts')
        if xarray_combine_by_coords_kwargs is None:
            xarray_combine_by_coords_kwargs = {}
        self.xarray_combine_by_coords_kwargs = {
            **self.xarray_combine_by_coords_kwargs,
            **xarray_combine_by_coords_kwargs,
        }
        self.threaded = threaded
        self._ds = None

        if data_format is not None:
            self.df['_data_format_'] = data_format.value
        else:
            self.df = self.df.rename(columns={format_column_name: '_data_format_'})

    def __repr__(self) -> str:
        return f'<{type(self).__name__}  (name: {self.key}, asset(s): {len(self.df)})>'

    def _get_schema(self) -> Schema:
        if self._ds is None:
            self._open_dataset()
            metadata: dict[str, typing.Any] = {'dims': {}, 'data_vars': {}, 'coords': ()}
            self._schema = Schema(
                datashape=None,
                dtype=None,
                shape=None,
                npartitions=None,
                extra_metadata=metadata,
            )
        return self._schema

    def _open_dataset(self):
        """Open dataset with xarray"""

        open_ds_func = _get_open_func(self.threaded)

        try:
            datasets = [
                open_ds_func(
                    record[self.path_column_name],
                    record[self.variable_column_name] if self.variable_column_name else None,
                    xarray_open_kwargs=_get_xarray_open_kwargs(
                        record['_data_format_'], self.xarray_open_kwargs, self.storage_options
                    ),
                    preprocess=self.preprocess,
                    expand_dims={
                        agg.attribute_name: [record[agg.attribute_name]]
                        for agg in self.aggregations
                        if agg.type.value == 'join_new'
                    },
                    requested_variables=self.requested_variables,
                    data_format=record['_data_format_'],
                    additional_attrs=record[~record.isnull()].to_dict(),
                    storage_options=self.storage_options,
                )
                for _, record in self.df.iterrows()
            ]

            if self.threaded:
                datasets = dask.compute(*datasets)
            if len(datasets) == 1 or not datasets[0].data_vars:
                self._ds = datasets[0]
            else:
                datasets = sorted(
                    datasets,
                    key=lambda ds: tuple(
                        f'{OPTIONS["attrs_prefix"]}/{agg.attribute_name}'
                        for agg in self.aggregations
                    ),
                )
                datasets = [
                    ds.set_coords(set(ds.variables) - set(ds.attrs[OPTIONS['vars_key']]))
                    for ds in datasets
                ]
                datasets = _harmonize_coord_precision(datasets)
                try:
                    self._ds = xr.combine_by_coords(
                        datasets, **self.xarray_combine_by_coords_kwargs
                    )
                except ValueError as exc:
                    if str(exc) in [
                        # Error message changed in https://github.com/pydata/xarray/commit/ad92a166ee301302a02cc6f975d0899430806a86
                        'Could not find any dimension coordinates to use to order the Dataset objects for concatenation',
                        'Could not find any dimension coordinates to use to order the datasets for concatenation',
                    ]:
                        warnings.warn(
                            'Attempting to concatenate datasets without valid dimension coordinates: retaining only first dataset.'
                            ' Request valid dimension coordinate to silence this warning.',
                            category=ConcatenationWarning,
                        )
                        self._ds = datasets[0]
                    else:
                        raise exc

            self._ds.attrs[OPTIONS['dataset_key']] = self.key

        except Exception as exc:
            raise ESMDataSourceError(
                f"""Failed to load dataset with key='{self.key}'
                 You can use `cat['{self.key}'].df` to inspect the assets/files for this key.
                 """
            ) from exc

    def to_dask(self):
        """Return xarray object (which will have chunks)"""
        self._load_metadata()
        return self._ds

    def close(self):
        """Delete open files from memory"""
        self._ds = None
        self._schema = None
