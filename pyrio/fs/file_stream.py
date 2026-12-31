import csv
import importlib
import os
import shutil
from collections.abc import Mapping
from contextlib import contextmanager
from itertools import chain
from pathlib import Path
from secrets import token_hex

from aldict import AliasDict

from pyrio.decorators import handle_consumed, pre_call, raise_if_consumed, terminal
from pyrio.exceptions import IllegalStateError, NoneTypeError, UnknownSuffixError, UnsupportedFormatError
from pyrio.streams import BaseStream, Stream
from pyrio.utils import DictItem

DSV_CONFIG = {
    ".csv": {
        "delimiter": ",",
    },
    ".tsv": {
        "delimiter": "\t",
    },
}

MAPPING_READ_CONFIG = AliasDict(
    {
        ".toml": {
            "import_mod": "tomllib",
            "callable": "load",
            "read_mode": "rb",
            "error": "TOMLDecodeError",
        },
        ".json": {
            "import_mod": "json",
            "callable": "load",
            "read_mode": "r",
            "error": "JSONDecodeError",
            "wrap_scalars": True,
        },
        ".yaml": {
            "import_mod": "pyrio.io.yaml_handler",
            "callable": "load",
            "read_mode": "r",
            "error": "YAMLError",
            "wrap_scalars": True,
        },
        ".xml": {
            "import_mod": "pyrio.io.xml_handler",
            "callable": "load",
            "read_mode": "rb",
            "error": "ExpatError",
            "extra_keys": ("include_root",),
        },
        ".ini": {
            "import_mod": "pyrio.io.ini_handler",
            "callable": "load",
            "read_mode": "r",
            "error": "ConfigParserError",
            "extra_keys": ("merge_defaults", "nest_sections", "split_lists", "unwrap_root"),
        },
        ".pickle": {
            "import_mod": "pickle",
            "callable": "load",
            "read_mode": "rb",
            "error": "UnpicklingError",
            "wrap_scalars": True,
        },
    },
    aliases={".yaml": ".yml", ".ini": ".cfg", ".pickle": ".pkl"},
)

MAPPING_WRITE_CONFIG = AliasDict(
    {
        ".toml": {
            "import_mod": "tomli_w",
            "callable": "dump",
            "write_mode": "wb",
            "supports_append": True,
            "default_null_handler": DictItem.replace_null("N/A", recursive=True),
        },
        ".json": {
            "import_mod": "json",
            "callable": "dump",
            "write_mode": "w",
            "supports_append": False,
        },
        ".yaml": {
            "import_mod": "pyrio.io.yaml_handler",
            "callable": "dump",
            "write_mode": "w",
            "supports_append": True,
        },
        ".xml": {
            "import_mod": "pyrio.io.xml_handler",
            "callable": "dump",
            "write_mode": "w",
            "supports_append": False,
            "extra_keys": ("xml_root",),
        },
        ".ini": {
            "import_mod": "pyrio.io.ini_handler",
            "callable": "dump",
            "write_mode": "w",
            "supports_append": True,
            "extra_keys": ("nest_sections", "join_lists", "wrap_root"),
        },
        ".pickle": {
            "import_mod": "pickle",
            "callable": "dump",
            "write_mode": "wb",
            "supports_append": False,
        },
    },
    aliases={".yaml": ".yml", ".ini": ".cfg", ".pickle": ".pkl"},
)

PLAIN_FORMATS = {
    ".txt",
    ".log",
    ".md",
    ".text",
    ".rst",
    ".out",
    ".err",
    ".diff",
    ".patch",
    ".adoc",
    ".wiki",
    # treat the following as plain text although they often contain YAML or other formats
    ".env",
    ".conf",
    ".config",
    ".properties",
}

KNOWN_FORMATS = {*DSV_CONFIG, *MAPPING_READ_CONFIG, *PLAIN_FORMATS}

SNIFF_FORMATS = (
    # NB: we skip sniffing for:
    # - pickle (wrong bytes can do "bad things")
    # - csv/tsv (too permissive, can easily steal plain text)
    # - yaml (PyYAML accepts many non-YAML strings as scalars,
    #       JSON can also load as YAML since it's largely a subset)
    ".json",
    ".toml",
    ".xml",
)


def _collect_extra_keys(config):
    return set(chain.from_iterable(cfg.get("extra_keys", ()) for cfg in config.values()))


# keyword arguments accepted by process() and save()
READ_OPTIONS = _collect_extra_keys(MAPPING_READ_CONFIG)
WRITE_OPTIONS = _collect_extra_keys(MAPPING_WRITE_CONFIG)

TEXT_OPTIONS = ("encoding", "errors", "newline")
PLAIN_WRITE_OPTIONS = ("delimiter", "header", "footer")

OPTIONS_HINT = "use '{param}' for options of the underlying library"


@pre_call(handle_consumed)
class FileStream(BaseStream):
    """Derived Stream class for querying files; maps file content to im-memory dict structures and vice versa"""

    # Dirty deeds for a nice-looking API
    def __init__(self, file_path):  # noqa
        """Creates Stream from a file"""
        pass

    def __new__(cls, file_path, f_open=None, f_read=None, format=None, default_to_plain=False, **kwargs):
        obj = super().__new__(cls)
        if file_path is None:
            raise NoneTypeError("File path cannot be None")

        iterable, obj._format = cls._try_read(file_path, f_open, f_read, format, default_to_plain, **kwargs)
        super(cls, obj).__init__(iterable)
        obj._file_path = file_path
        return obj

    @classmethod
    def process(cls, file_path, *, f_open=None, f_read=None, format=None, default_to_plain=False, **kwargs):
        """Creates Stream from a file with advanced reading options.

        'format' forces a file reader (bare or dotted, e.g. 'json' / '.json').

        If the file cannot be parsed with the reader for its format or extension, an error is raised.
        'default_to_plain' reads it as plain text instead, and skips 'sniffing' of unknown extensions.
        """
        cls._check_options(kwargs, READ_OPTIONS, OPTIONS_HINT.format(param="f_read"))
        return cls.__new__(cls, file_path, f_open, f_read, format, default_to_plain, **kwargs)

    # ### reading from file ###
    @classmethod
    def _try_read(cls, file_path, f_open=None, f_read=None, format=None, default_to_plain=False, **kwargs):
        path = cls._get_file_path(file_path)
        f_open = f_open or {}
        f_read = f_read or {}

        suffix = path.suffix.lower() if format is None else cls._normalize_format(format)
        is_known = suffix in KNOWN_FORMATS
        formats = [suffix]
        if not (is_known or default_to_plain):
            # toml and xml are read in binary mode, which doesn't accept text options
            formats += (".json",) if any(opt in f_open for opt in TEXT_OPTIONS) else SNIFF_FORMATS

        for i, fmt in enumerate(formats):
            # NB: caller f_read is format-specific - subsequent sniff candidates get empty config
            data, err = cls._read_file(path, fmt, f_open, f_read if i == 0 else {}, **kwargs)
            if err is None:
                if not is_known and not data and fmt == ".toml":
                    continue  # don't treat blank and comment-only text as valid TOML
                return data, fmt
            if isinstance(err, UnicodeDecodeError):
                raise err
            if is_known and not default_to_plain:
                raise err

        data, err = cls._read_plain(path, f_open)
        if err is not None:
            raise err
        return data, ".txt"

    @staticmethod
    def _normalize_format(fmt):
        if not (isinstance(fmt, str) and (name := fmt.strip().lower())):
            raise UnsupportedFormatError(f"Invalid format: {fmt!r}")

        if not name.startswith("."):
            name = f".{name}"

        if name not in KNOWN_FORMATS:
            raise UnsupportedFormatError(f"Unsupported format: {fmt!r}")
        return name

    @classmethod
    def _read_file(cls, path, suffix, f_open=None, f_read=None, **kwargs):
        if suffix in DSV_CONFIG:
            return cls._read_dsv(path, suffix, f_open, f_read)
        elif suffix in MAPPING_READ_CONFIG:
            return cls._read_mapping(path, suffix, f_open, f_read, **kwargs)
        elif suffix in PLAIN_FORMATS:
            return cls._read_plain(path, f_open)
        return None, UnknownSuffixError()

    @classmethod
    def _read_dsv(cls, path, suffix, f_open, f_read):
        f_open = {"newline": "", **f_open}
        f_read = {"delimiter": DSV_CONFIG[suffix]["delimiter"], **f_read}
        try:
            return cls._load_data(path, f_open, lambda f: tuple(csv.DictReader(f, **f_read))), None
        except (csv.Error, UnicodeDecodeError) as err:
            return None, err

    @classmethod
    def _read_mapping(cls, path, suffix, f_open, f_read, **kwargs):
        config = MAPPING_READ_CONFIG[suffix]
        mod = config["import_mod"]
        load = getattr(importlib.import_module(mod), config["callable"])
        parse_err = getattr(importlib.import_module(mod), config["error"])

        f_open = {"mode": config["read_mode"], **f_open}
        extra = {k: kwargs[k] for k in config.get("extra_keys", ()) if k in kwargs}

        def _mapping_loader(f):
            data = load(f, **f_read, **extra)
            if config.get("wrap_scalars") and not isinstance(data, (Mapping, list, tuple)):
                # make plain values iterable
                return (data,)
            return data

        try:
            return cls._load_data(path, f_open, _mapping_loader), None
        except (parse_err, EOFError, UnicodeDecodeError) as err:  # empty pickle raises EOFError
            return None, err

    @classmethod
    def _read_plain(cls, path, f_open):
        try:
            return cls._load_data(path, f_open, tuple), None
        except UnicodeDecodeError as err:
            return None, err

    @staticmethod
    def _load_data(path, f_open, loader):
        with open(path, **f_open) as f:
            return loader(f)

    # ### writing to file ###
    @terminal
    def save(
        self,
        file_path=None,
        *,
        f_open=None,
        f_write=None,
        null_handler=None,
        materialize="dict",
        **kwargs,
    ):
        """Writes Stream to a new file (or updates an existing one) with advanced 'writing' options passed by the user.

        'materialize' controls how the stream becomes the object passed to mapping dumpers (json/yaml/toml/xml/ini/pickle).
        One of: 'dict' (default), 'list', 'tuple', 'raw' (exactly one element),
        or a callable receiving this stream and returning the payload.
        """
        self._check_options(kwargs, WRITE_OPTIONS, OPTIONS_HINT.format(param="f_write"))
        path = self._prepare_file_path(file_path)

        f_open = f_open or {}
        f_write = f_write or {}

        suffix = path.suffix.lower()
        if path == Path(self._file_path) and suffix not in chain(DSV_CONFIG, MAPPING_WRITE_CONFIG):
            # source file with unknown or plain extension: keep the format it was read with
            suffix = self._format

        if suffix in DSV_CONFIG:
            self._write_dsv(path, suffix, f_open, f_write, null_handler)
        elif suffix in MAPPING_WRITE_CONFIG:
            self._write_mapping(
                path, suffix, f_open, f_write, null_handler, materialize=materialize, **kwargs
            )
        else:
            self._write_plain(path, f_open, f_write, null_handler)

    def _write_dsv(self, path, suffix, f_open, f_write, null_handler=None):
        if null_handler:
            self.map(null_handler)
        output = self.map(self._row_as_dict).to_tuple()

        f_open = {"mode": "w", "newline": "", **f_open}
        f_write = {
            "delimiter": DSV_CONFIG[suffix]["delimiter"],
            "fieldnames": output[0].keys() if output else (),
            **f_write,
        }
        with self._atomic_write(path, f_open) as f:  # noqa
            writer = csv.DictWriter(f, **f_write)
            if not f.tell():  # skip header when appending to existing rows
                writer.writeheader()
            writer.writerows(output)

    @staticmethod
    def _row_as_dict(row):
        if isinstance(row, dict):
            return row
        if isinstance(row, Mapping):
            return dict(row)
        return Stream(row).to_dict()

    def _write_mapping(self, path, suffix, f_open, f_write, null_handler=None, materialize="dict", **kwargs):
        config = MAPPING_WRITE_CONFIG[suffix]
        if existing_null_handler := null_handler or config.get("default_null_handler"):
            self.map(existing_null_handler)  # noqa

        output = self._materialize(materialize)
        extra = {k: kwargs[k] for k in config.get("extra_keys", ()) if k in kwargs}
        f_open = {"mode": config["write_mode"], **f_open}
        if "a" in f_open["mode"] and not config["supports_append"]:
            raise ValueError(f"Cannot append to '{suffix}' format")

        dump = getattr(importlib.import_module(config["import_mod"]), config["callable"])
        with self._atomic_write(path, f_open) as f:  # noqa
            dump(output, f, **f_write, **extra)

    def _materialize(self, materialize):
        if callable(materialize):
            return materialize(self)

        if materialize in {"dict", "list", "tuple"}:
            return getattr(self, f"to_{materialize}")()

        if materialize == "raw":
            if len(items := self.to_list()) != 1:
                raise ValueError(f"materialize='raw' requires exactly 1 element, got {len(items)}")
            return items[0]

        raise ValueError(
            f"Unsupported materialize={materialize!r}; expected 'dict', 'list', 'tuple', 'raw', or callable"
        )

    def _write_plain(self, path, f_open, f_write, null_handler=None):
        self._check_options(f_write, PLAIN_WRITE_OPTIONS, f"plain text accepts {PLAIN_WRITE_OPTIONS}")
        if null_handler:
            self.map(null_handler)
        f_open = {"mode": "w", **f_open}

        if "delimiter" in f_write:
            output = self.to_string(f_write["delimiter"])
        else:
            *lines, last = self.map(str).to_list() or [""]  # lines=[], last="" if stream is empty
            output = "".join(line if line.endswith("\n") else f"{line}\n" for line in lines) + last
        header = f_write.get("header", "")
        footer = f_write.get("footer", "")
        if header or footer:
            output = f"{header}{output}{footer}"

        with self._atomic_write(path, f_open) as f:  # noqa
            f.write(output)

    # ### helpers ###
    @staticmethod
    def _check_options(options, allowed, hint):
        if unknown := [key for key in options if key not in allowed]:
            raise TypeError(f"Unknown options: {unknown}, {hint}")

    @staticmethod
    def _get_file_path(file_path, read_mode=True):
        path = Path(file_path)
        if read_mode and not path.exists():
            raise FileNotFoundError(f"No such file or directory: '{file_path}'")
        if path.is_dir():
            raise IsADirectoryError(f"Given path '{file_path}' is a directory")
        return path

    def _prepare_file_path(self, file_path):
        if file_path is None:
            file_path = self._file_path
        path = self._get_file_path(file_path, read_mode=False)
        if path.exists():
            if not path.is_file():
                raise ValueError(f"Given path '{file_path}' is not a regular file")
            if not os.access(path, os.W_OK):
                raise PermissionError(f"Given file '{file_path}' is read-only")
        return path

    @contextmanager
    def _atomic_write(self, path, f_open):
        mode = f_open["mode"]
        if any(m in mode for m in ("r", "x")):
            raise ValueError(f"Unsupported mode for saving: {mode!r}; expected 'w' or 'a'")

        path = path.resolve()
        tmp_path = self._prepare_tmp_path(path)
        replaced = False
        try:
            if "a" in mode and path.exists():
                shutil.copyfile(path, tmp_path)

            with open(tmp_path, **f_open) as f:
                yield f

            os.replace(tmp_path, path)
            replaced = True
        finally:
            if not replaced:
                tmp_path.unlink(missing_ok=True)

    def _prepare_tmp_path(self, path):
        tmp_path = path.with_name(f".{path.name}.{token_hex(8)}.tmp")
        if path.exists():
            tmp_path.touch(mode=0o600, exist_ok=False)
            shutil.copymode(path, tmp_path)
        return tmp_path

    def __repr__(self):
        try:
            raise_if_consumed(self)
            n = len(self._iterable)
        except (TypeError, IllegalStateError):
            count = ""
        else:
            count = f", {n} elements"

        return f"{self.__class__.__name__}.of({self._file_path!r}{count})"
