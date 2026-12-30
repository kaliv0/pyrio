import yaml

YAMLError = yaml.YAMLError


def load(file_handler, **kwargs):
    if (parse_float := kwargs.pop("parse_float", None)) is None:
        return yaml.safe_load(file_handler, **kwargs)

    class Loader(yaml.SafeLoader):
        pass

    Loader.add_constructor(
        "tag:yaml.org,2002:float",
        lambda loader, node: parse_float(loader.construct_scalar(node)),
    )
    return yaml.load(file_handler, Loader=Loader)


def dump(data, file_handler, **kwargs):
    yaml.dump(data, file_handler, **{"Dumper": yaml.SafeDumper, "sort_keys": False, **kwargs})
