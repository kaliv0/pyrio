import yaml

YAMLError = yaml.YAMLError


def load(file_handler, **kwargs):
    if (parse_float := kwargs.pop("parse_float", None)) is None:
        data = yaml.safe_load(file_handler, **kwargs)
    else:

        class Loader(yaml.SafeLoader):
            pass

        Loader.add_constructor(
            "tag:yaml.org,2002:float",
            lambda loader, node: parse_float(loader.construct_scalar(node)),
        )
        data = yaml.load(file_handler, Loader=Loader)

    if data is None:
        # blank document is loaded as None, same as explicit null
        file_handler.seek(0)
        if yaml.compose(file_handler) is None:
            return {}
    return data


def dump(data, file_handler, **kwargs):
    yaml.dump(data, file_handler, **{"Dumper": yaml.SafeDumper, "sort_keys": False, **kwargs})
