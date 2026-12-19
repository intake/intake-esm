from __future__ import annotations

import datetime
import json
import os
import typing
import warnings
from abc import ABC, abstractmethod
from ast import literal_eval

import fsspec
import pandas as pd
import polars as pl
import pydantic
from pydantic import ConfigDict

__filetypes__ = ['csv', 'csv.bz2', 'csv.gz', 'csv.zip', 'csv.xz', 'csv.zst', 'parquet']


class FramesModel(pydantic.BaseModel):
    """A Pydantic model to represent our collection of dataframes - pandas, polars,
    and lazyframe."""

    df: pd.DataFrame | None = None
    lf: pl.LazyFrame | None = None

    model_config = ConfigDict(validate_assignment=True, arbitrary_types_allowed=True)

    @pydantic.model_validator(mode='after')
    def ensure_some(self) -> typing.Self:
        """
        Make sure at least one of df, or lf is set.
        """
        if self.df is None and self.lf is None:
            raise AssertionError('At least one of df, or lf must be set')
        return self

    @property
    def pandas(self) -> pd.DataFrame:
        """Return the pandas DataFrame, instantiating it if necessary."""
        if self.df is not None:
            return self.df

        pl_df = self.lf.collect(engine='streaming')  # type: ignore[union-attr]
        self.df = pl_df.to_pandas(use_pyarrow_extension_array=True)
        return self.df

    @property
    def polars(self) -> pl.DataFrame:
        """Return the polars DataFrame, instantiating it preferentially from the
        lazyframe but from the pandas dataframe if not."""

        if self.lf is not None:
            return self.lf.collect()

        pl_df = pl.from_pandas(self.df)
        self.lf = pl_df.lazy()

        return pl_df

    @property
    def lazy(self) -> pl.LazyFrame:
        """Return the polars LazyFrame, instantiating it if necessary."""
        if self.lf is not None:
            return self.lf

        # Otherwise, it must be none - so lets create the lazyframe now. We use the
        # self.polars property, so we can cascade to creating it from the pandas dataframe
        # if necessary.
        self.lf = self.polars.lazy()
        return self.lf

    @property
    def columns_with_iterables(self) -> set[str]:
        """Return a set of columns that have iterables, preferentially using
        `self.lazy` > `self.polars` > `self.pandas` to minimise overhead."""

        trunc_df = None
        if self.lf is not None and (trunc_df := self.lazy.head(1).collect()).is_empty():
            return set()

        if self.df is not None and self.df.empty:
            return set()

        if trunc_df is None:
            trunc_df = self.lazy.head(1).collect()

        colnames, dtypes = trunc_df.columns, trunc_df.dtypes
        return {colname for colname, dtype in zip(colnames, dtypes) if dtype == pl.List}

    def unique(self) -> pd.Series:
        """Collect all distinct values in a single streaming query."""
        # Materialized frames may have been edited since the lazy scan was created.
        if self.df is not None:
            lazy = pl.from_pandas(self.df).lazy()
        elif self.pl_df is not None:
            lazy = self.pl_df.lazy()
        else:
            lazy = self.lazy

        def values(index, dtype):
            # Select by position so names like '*' aren't interpreted as selectors.
            col = pl.nth(index)
            if dtype == pl.List:
                col = col.explode()
                dtype = dtype.inner
            col = col.drop_nulls()
            if dtype in (pl.List, pl.Array):
                # Polars 1.34 cannot deduplicate nested strings directly in a single query.
                return pl.struct(col).unique(maintain_order=True).struct[0].implode()
            return col.unique(maintain_order=True).implode()

        schema = lazy.collect_schema()
        exprs = [values(i, dtype) for i, dtype in enumerate(schema.dtypes())]
        if not exprs:
            return pd.Series({})
        result = lazy.select(exprs).collect(engine='streaming')

        def as_list(column):
            # Python datetime and timedelta truncate nanoseconds to microseconds.
            dtype = schema[column.name]
            series = column[0]
            if isinstance(dtype, pl.Datetime) and dtype.time_unit == 'ns':
                return [
                    pd.Timestamp(n, unit='ns', tz=dtype.time_zone) for n in series.cast(pl.Int64)
                ]
            if series.dtype == pl.Duration('ns'):
                return [pd.Timedelta(n, unit='ns') for n in series.cast(pl.Int64)]
            return series.to_list()

        return pd.Series({col.name: as_list(col) for col in result})

    def nunique(self) -> pd.Series:
        """Return a series of the number of unique values for each column in the catalog."""
        return pd.Series(
            {
                colname: (
                    self.polars.get_column(colname).explode().n_unique()
                    if self.polars.schema[colname] == pl.List
                    else self.polars.get_column(colname).n_unique()
                )
                for colname in self.polars.columns
            }
        )


class CatalogFileReader(ABC):
    """Abstracts away some of the complexity related to reading dataframes"""

    def __init__(
        self,
        catalog_file: pydantic.StrictStr | None,
        storage_options: dict[str, typing.Any],
        **read_kwargs,
    ):
        self.catalog_file = catalog_file
        self.storage_options = storage_options
        self.read_kwargs = read_kwargs

        if self.catalog_file is None:
            raise AssertionError('catalog_file must be set to a valid file path or URL')

        self._frames: FramesModel | None = None

    @abstractmethod
    def read(self) -> None: ...

    @property
    def frames(self) -> FramesModel:
        """Return the FramesModel containing the dataframes read from the catalog file."""
        if self._frames is None:
            self.read()
        return self._frames  # type: ignore[return-value]


class PolarsCsvReader(CatalogFileReader):
    """A driver to read catalog files from csv using polars"""

    def __init__(
        self,
        catalog_file: pydantic.StrictStr | None,
        storage_options: dict[str, typing.Any],
        **read_kwargs,
    ):
        super().__init__(catalog_file, storage_options, **read_kwargs)

    def read(self) -> None:
        """Read a catalog file stored as a csv using polars"""
        converters = self.read_kwargs.pop('converters', {})  # Hack
        # Polars can't run arbitrary converters, so we only handle literal_eval, which
        # intake-esm uses to read iterable columns. Warn about the rest.
        iterable_columns = [k for k, v in converters.items() if v is literal_eval]
        if ignored := [k for k in converters if k not in iterable_columns]:
            warnings.warn(
                f'PolarsCsvReader does not support converters other than literal_eval. '
                f'The following columns will not be converted: {ignored}. '
                "Use df_reader='pandas' to apply them.",
                UserWarning,
                stacklevel=2,
            )
        schema_overrides = self.read_kwargs.get('schema_overrides', {})
        iterable_dtypes = {k: v for k, v in schema_overrides.items() if k in iterable_columns}
        if iterable_dtypes:
            self.read_kwargs['schema_overrides'] = {
                k: v for k, v in schema_overrides.items() if k not in iterable_columns
            }

        lf = pl.scan_csv(
            self.catalog_file,
            storage_options=self.storage_options,
            infer_schema=False,
            **self.read_kwargs,
        )

        lf = lf.with_columns(
            [
                pl.col(colname)
                .str.replace('^.', '[')  # Replace first/last chars with [ or ].
                .str.replace('.$', ']')  # set/tuple => list
                .str.replace(',]$', ']')  # Remove trailing commas
                .str.replace_all(
                    "'", '"'
                )  # This is to do with the JSON spec - single versus double quotes
                .str.json_decode(dtype=pl.List(pl.Utf8))
                for colname in iterable_columns
            ]
        )
        if iterable_dtypes:
            lf = lf.with_columns([pl.col(k).cast(v) for k, v in iterable_dtypes.items()])
        self._frames = FramesModel(lf=lf)


class PolarsParquetReader(CatalogFileReader):
    """A driver to read catalog files from parquet using polars"""

    def __init__(
        self,
        catalog_file: pydantic.StrictStr | None,
        storage_options: dict[str, typing.Any],
        **read_kwargs,
    ):
        if read_kwargs.get('converters') is not None:
            # Polars read_parquet does not support converters, so we need to remove them from the read_kwargs
            # And warn if anything other than literal_eval is used as a converter, since that will not work with polars
            _mistaken_converters = [
                k for k, v in read_kwargs.get('converters', {}).items() if v is not literal_eval
            ]
            if _mistaken_converters:
                warnings.warn(
                    f'PolarsParquetReader does not support converters other than literal_eval. '
                    f'The following columns will not be converted: {_mistaken_converters}',
                    UserWarning,
                    stacklevel=2,
                )
            read_kwargs.pop('converters', None)
        super().__init__(catalog_file, storage_options, **read_kwargs)

    def read(self) -> None:
        """Read a catalog file stored as a parquet using polars"""
        lf = pl.scan_parquet(
            self.catalog_file,  # type: ignore[arg-type]
            storage_options=self.storage_options,
            **self.read_kwargs,
        )
        self._frames = FramesModel(lf=lf)


class PandasCsvReader(CatalogFileReader):
    """A driver to read catalog files from csv using pandas"""

    def __init__(
        self,
        catalog_file: pydantic.StrictStr | None,
        storage_options: dict[str, typing.Any],
        **read_kwargs,
    ):
        super().__init__(catalog_file, storage_options, **read_kwargs)

    def read(self) -> None:
        """Read a catalog file stored as a csv using pandas, casting all iterable
        columns to tuples"""
        df = pd.read_csv(
            self.catalog_file,
            storage_options=self.storage_options,
            **self.read_kwargs,
        )
        if iterable_coldict := self.read_kwargs.get('converters', {}):
            iterable_columns = [k for k, v in iterable_coldict.items() if v is literal_eval]
            df[iterable_columns] = df[iterable_columns].map(tuple)
        self._frames = FramesModel(df=df)


class PandasParquetReader(CatalogFileReader):
    """A driver to read catalog files from csv using pandas"""

    def __init__(
        self,
        catalog_file: pydantic.StrictStr | None,
        storage_options: dict[str, typing.Any],
        **read_kwargs,
    ):
        super().__init__(catalog_file, storage_options, **read_kwargs)

    def read(self) -> None:
        raise NotImplementedError('PandasDriver does not currently support reading parquet files')


class CatalogFileWriter:
    """Abstracts away some of the complexity related to writing dataframes.
    Should only be used with catalog_type='dict' to write catalogs with the
    data embedded in the json file.
    """

    @classmethod
    def write(
        cls,
        data: dict,
        df: pd.DataFrame,
        name: str,
        *,
        columns_with_iterables: list[str] | None = None,
        write_kwargs: dict,
        directory: str | None = None,
        catalog_type: str = 'dict',
        file_format: str = 'csv',
        json_dump_kwargs: dict | None = None,
        storage_options: dict[str, typing.Any] | None = None,
    ) -> None:
        data, fs, json_file_name, mapper = cls._common(name, directory, storage_options, data)
        _tmp_df = cls._prepare_dataframe(df, columns_with_iterables or [])

        data['catalog_dict'] = _tmp_df.to_dict(orient='records')

        with fs.open(json_file_name, 'w') as outfile:
            json_kwargs = {'indent': 2}
            json_kwargs |= json_dump_kwargs or {}
            json.dump(data, outfile, **json_kwargs)  # type: ignore[arg-type]

        print(f'Successfully wrote ESM catalog json file to: {json_file_name}')

    @staticmethod
    def _prepare_dataframe(df: pd.DataFrame, columns_with_iterables: list[str]) -> pd.DataFrame:
        """Iterable columns are held as tuples (or arrays) internally, but are always
        written out as lists, regardless of the bracket style in the original catalog file.
        """
        result = df.copy(deep=True)
        for colname in columns_with_iterables:
            result[colname] = result[colname].astype(object).apply(list)
        return result

    @staticmethod
    def _common(
        name: str,
        directory: str | None,
        storage_options: dict[str, typing.Any] | None,
        data: dict,
    ) -> tuple[dict, typing.Any, str, fsspec.FSMap]:
        """
        Common functionality for writing catalog files.
        """

        # Check if the directory is None, and if it is, set it to the current directory
        if directory is None:
            directory = os.getcwd()

        # Configure the fsspec mapper and associated filenames
        storage_options = storage_options if storage_options is not None else {}
        mapper = fsspec.get_mapper(f'{directory}', **storage_options)
        fs = mapper.fs
        json_file_name = fs.unstrip_protocol(f'{mapper.root}/{name}.json')

        for key in {'catalog_dict', 'catalog_file'}:
            data.pop(key, None)

        data['id'] = name
        data['last_updated'] = datetime.datetime.now(datetime.timezone.utc).strftime(
            '%Y-%m-%dT%H:%M:%SZ'
        )

        return data, fs, json_file_name, mapper


class PandasCsvWriter(CatalogFileWriter):
    """A driver to write catalog files to csv using pandas"""

    @classmethod
    def write(
        cls,
        data: dict,
        df: pd.DataFrame,
        name: str,
        *,
        columns_with_iterables: list[str] | None = None,
        write_kwargs: dict,
        directory: str | None = None,
        catalog_type: str = 'file',
        file_format: str = 'csv',
        json_dump_kwargs: dict | None = None,
        storage_options: dict[str, typing.Any] | None = None,
    ) -> None:
        data, fs, json_file_name, mapper = cls._common(name, directory, storage_options, data)
        csv_file_name = fs.unstrip_protocol(f'{mapper.root}/{name}.csv')
        _tmp_df = cls._prepare_dataframe(df, columns_with_iterables or [])

        csv_kwargs: dict[str, typing.Any] = {'index': False}
        csv_kwargs |= write_kwargs or {}
        compression = csv_kwargs.get('compression', '')
        extensions = {'gzip': '.gz', 'bz2': '.bz2', 'zip': '.zip', 'xz': '.xz'}

        csv_file_name = f'{csv_file_name}{extensions.get(compression, "")}'
        data['catalog_file'] = str(csv_file_name)
        with fs.open(csv_file_name, 'wb') as csv_outfile:
            _tmp_df.to_csv(csv_outfile, **csv_kwargs)

        with fs.open(json_file_name, 'w') as outfile:
            json_kwargs = {'indent': 2}
            json_kwargs |= json_dump_kwargs or {}
            json.dump(data, outfile, **json_kwargs)  # type: ignore[arg-type]

        print(f'Successfully wrote ESM catalog json file to: {json_file_name}')


class PandasParquetWriter(CatalogFileWriter):
    """A driver to write catalog files to parquet using pandas"""

    @classmethod
    def write(
        cls,
        data: dict,
        df: pd.DataFrame,
        name: str,
        *,
        columns_with_iterables: list[str] | None = None,
        directory: str | None = None,
        catalog_type: str = 'file',
        file_format: str = 'parquet',
        write_kwargs: dict,
        json_dump_kwargs: dict | None = None,
        storage_options: dict[str, typing.Any] | None = None,
    ) -> None:
        data, fs, json_file_name, mapper = cls._common(name, directory, storage_options, data)
        pq_file_name = fs.unstrip_protocol(f'{mapper.root}/{name}.parquet')

        pq_kwargs = {'index': False} | (write_kwargs or {})

        data['catalog_file'] = str(pq_file_name)
        _tmp_df = cls._prepare_dataframe(df, columns_with_iterables or [])
        with fs.open(pq_file_name, 'wb') as pq_outfile:
            _tmp_df.to_parquet(pq_outfile, **pq_kwargs)

        with fs.open(json_file_name, 'w') as outfile:
            json_kwargs = {'indent': 2}
            json_kwargs |= json_dump_kwargs or {}
            json.dump(data, outfile, **json_kwargs)  # type: ignore[arg-type]

        print(f'Successfully wrote ESM catalog json file to: {json_file_name}')


class PolarsCsvWriter(CatalogFileWriter):
    """A driver to write catalog files to csv using polars"""

    @classmethod
    def write(
        cls,
        data: dict,
        df: pd.DataFrame,
        name: str,
        *,
        write_kwargs: dict,
        directory: str | None = None,
        catalog_type: str = 'dict',
        file_format: str = 'csv',
        json_dump_kwargs: dict | None = None,
        storage_options: dict[str, typing.Any] | None = None,
    ) -> None:
        raise NotImplementedError('TODO')


class PolarsParquetWriter(CatalogFileWriter):
    """A driver to write catalog files to parquet using polars"""

    @classmethod
    def write(
        cls,
        data: dict,
        df: pd.DataFrame,
        name: str,
        *,
        write_kwargs: dict,
        directory: str | None = None,
        catalog_type: str = 'dict',
        file_format: str = 'csv',
        json_dump_kwargs: dict | None = None,
        storage_options: dict[str, typing.Any] | None = None,
    ) -> None:
        raise NotImplementedError('TODO')
