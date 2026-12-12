# Connectors

RTDIP SDK provides functionality to connect to and query its data using connectors. Below is a list of the available connectors.

## ODBC

### Databricks SQL Connector

<!-- --8<-- [start:databrickssql] -->

Enables connectivity to Databricks using the [Databricks SQL Connector](https://pypi.org/project/databricks-sql-connector/) which does not require any ODBC installation. 

RTDIP uses Databricks SQL Connector 4.7 or later within the 4.x series, with its
`pyarrow` extra enabled for Arrow result fetching. SDK dependencies require
PyArrow 26.0.1 or later, NumPy 2.x, OAuthLib 4.0.1 or later within the 4.x
series, and Thrift 0.24.0 or later. Upgrade the SDK and resolve its dependencies
together rather than retaining the connector 3.6.x constraints. Python 3.11 and
3.12 are supported; Python 3.10 users must upgrade Python to use this release.
The PySpark extra requires PySpark 3.5.10 or later within the 3.5 series and
Delta Lake 3.3.3 or later within the 3.3 series. The conda environment installs
PySpark and gRPC through pip to avoid native library conflicts with conda Arrow.
PySpark 3.5.10's pandas API (`pyspark.pandas`) cannot be imported with NumPy 2;
it is not supported with this dependency combination.

For more information refer to this [documentation](https://docs.databricks.com/dev-tools/python-sql-connector.html) and for the specific implementation within the RTDIP SDK, refer to this [link](https://www.rtdip.io/sdk/code-reference/query/connectors/db-sql-connector/).

```python
from rtdip_sdk.connectors import DatabricksSQLConnection

server_hostname = "server_hostname"
http_path = "http_path"
access_token = "token"

connection = DatabricksSQLConnection(server_hostname, http_path, access_token)
```

Replace **server_hostname**, **http_path** and **access_token** with your own information.

<!-- --8<-- [end:databrickssql] -->

<!-- --8<-- [start:odbcconnectors] -->

### PYODBC SQL Connector

[PYDOBC](https://pypi.org/project/pyodbc/) is a popular python package for querying data using ODBC. Refer to their [documentation](https://github.com/mkleehammer/pyodbc/wiki) for more information about pyodbc, how to install it and how you can leverage it in your code.

!!! Warning
    The RTDIP SDK does not specify `pyodbc` as one of its package dependencies. It will need to be installed into your environment separately.

View information about how pyodbc is implemented in the RTDIP SDK [here.](https://www.rtdip.io/sdk/code-reference/query/connectors/pyodbc-sql-connector/)

```python
from rtdip_sdk.connectors import PYODBCSQLConnection

server_hostname = "server_hostname"
http_path = "http_path"
access_token = "token"
driver_path = "/Library/simba/spark/lib/libsparkodbc_sbu.dylib"

connection = PYODBCSQLConnection(driver_path, sever_hostname, http_path, access_token)
```

Replace **server_hostname**, **http_path** and **access_token** with your own information.

### TURBODBC SQL Connector 

Turbodbc is a powerful python ODBC package that has advanced options for querying performance. Find out more about installing it on your operation system and what Turbodbc can do [here](https://turbodbc.readthedocs.io/en/latest/) and refer to this [documentation](https://www.rtdip.io/sdk/code-reference/query/connectors/turbodbc-sql-connector/) for more information about how it is implemented in the RTDIP SDK.

!!! Warning
    The RTDIP SDK does not specify `turbodbc` as one of its package dependencies. It will need to be installed into your environment separately.

```python
from rtdip_sdk.connectors import TURBODBCSQLConnection

server_hostname = "server_hostname"
http_path = "http_path"
access_token = "token"

connection = TURBODBCSQLConnection(server_hostname, http_path, access_token)
```

Replace **server_hostname**, **http_path** and **access_token** with your own information.

<!-- --8<-- [end:odbcconnectors] -->

## Spark 

### Spark Connector 

<!-- --8<-- [start:sparkconnector] -->

The Spark Connector enables querying of data using a Spark Session. This is useful for querying local instances of Spark or Delta. However, the most useful application of this connector is to leverage [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) to enable connecting to a remote Spark Cluster to provide the compute for the query being run from a local machine.

```python
from rtdip_sdk.connectors import SparkConnection

spark_server = "spark_server"
access_token = "my_token"

spark_remote = "sc://{}:443;token={}".format(spark_server, access_token)
connection = SparkConnection(spark_remote=spark_remote)
```

Replace the **access_token** with your own authentiction token.

<!-- --8<-- [end:sparkconnector] -->