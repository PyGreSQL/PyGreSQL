Module functions and constants
==============================

.. currentmodule:: pg

The :mod:`pg` module defines a few functions that allow you to connect
to a database and to define "default variables" that override
the environment variables used by PostgreSQL.

These "default variables" were designed to allow you to handle general
connection parameters without heavy code in your programs. You can prompt the
user for a value, put it in the default variable, and forget it, without
having to modify your environment.

All variables are set to ``None`` at module initialization, specifying that
standard environment variables should be used.

connect -- Open a PostgreSQL connection
---------------------------------------

.. function:: connect([dbname], [host], [port], [opt], [user], [passwd], [nowait])

    Open a :mod:`pg` connection

    :param dbname: name of connected database (*None* = :data:`defbase`)
    :type dbname: str, bytes or None
    :param host: name of the server host (*None* = :data:`defhost`)
    :type host: str, bytes or None
    :param port: port used by the database server (-1 or *None* =
        :data:`defport`)
    :type port: int or None
    :param opt: connection options (*None* = :data:`defopt`)
    :type opt: str, bytes or None
    :param user: PostgreSQL user (*None* = :data:`defuser`)
    :type user: str, bytes or None
    :param passwd: password for user (*None* = :data:`defpasswd`)
    :type passwd: str, bytes or None
    :param nowait: whether the connection should happen asynchronously
    :type nowait: bool
    :returns: If successful, the :class:`Connection` handling the connection
    :rtype: :class:`Connection`
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: parameters containing NUL characters, or a port
        that is not between 1 and 65535 (other than -1)
    :raises UnicodeEncodeError: parameters that cannot be encoded as UTF-8
    :raises pg.ConnectError: the connection could not be established
        (a subclass of :exc:`pg.OperationalError`)
    :raises MemoryError: the connection object could not be allocated

This function opens a connection to a specified database on a given
PostgreSQL server. You can use keywords here, as described in the
Python tutorial. The names of the keywords are the name of the
parameters given in the syntax line. The ``opt`` parameter can be used
to pass command-line options to the server. For a precise description
of the parameters, please refer to the PostgreSQL user manual.
See :meth:`Connection.poll` for a description of the ``nowait`` parameter.
The parameters given as ``str`` are encoded as UTF-8, since there is no
client encoding before the connection has been established. They can
also be passed as ``bytes``, which are passed unchanged.

If you want to add additional parameters not specified here, you must
pass a connection string or a connection URI instead of the ``dbname``
(as in ``con3`` and ``con4``  in the following example).

.. versionchanged:: 5.2
    Support for asynchronous connections via the ``nowait`` parameter.

.. versionchanged:: 6.3
    The parameters can also be passed as ``bytes``, and ``None`` can be
    passed as ``port``.

Example::

    import pg

    con1 = pg.connect('testdb', 'myhost', 5432, None, 'bob', None)
    con2 = pg.connect(dbname='testdb', host='myhost', user='bob')
    con3 = pg.connect('host=myhost user=bob dbname=testdb connect_timeout=10')
    con4 = pg.connect('postgresql://bob@myhost/testdb?connect_timeout=10')


get_pqlib_version -- get the version of libpq
---------------------------------------------

.. function:: get_pqlib_version()

    Get the version of libpq that is being used by PyGreSQL

    :returns: the version of libpq
    :rtype: int
    :raises TypeError: too many arguments

The number is formed by multiplying the major version of libpq by 10000
and adding the minor version. For example, version 15.4 will be returned
as 150004.

.. versionadded:: 5.2

get/set_defhost -- default server host
--------------------------------------

The following functions get and set the default values of the
connection parameters that are used by :func:`connect` when the
parameters are not passed. Environment variables won't be looked up by
these functions. The string values can also be set as ``bytes``, which
are then passed unchanged to libpq and also returned as ``bytes``, while
values set as ``str`` are encoded as UTF-8 when connecting.

.. versionchanged:: 6.3
    The values can also be set as ``bytes``, and ``None`` can be passed
    to :func:`set_defport`. Invalid ports raise a :exc:`ValueError` now.

.. function:: get_defhost()

    Get the default host

    :returns: the current default host
    :rtype: str, bytes or None
    :raises TypeError: too many arguments

This function returns the current default host,
or ``None`` if the environment variables should be used.

.. function:: set_defhost(host)

    Set the default host

    :param host: the new default host
    :type host: str, bytes or None
    :returns: the previous default host
    :rtype: str, bytes or None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a value containing NUL characters

This function sets the default host for new connections.
If ``None`` is passed, environment variables will be used
in future connections. It returns the previous setting.

get/set_defport -- default server port
--------------------------------------

.. function:: get_defport()

    Get the default port

    :returns: the current default port
    :rtype: int or None
    :raises TypeError: too many arguments

This function returns the current default port,
or ``None`` if the environment variables should be used.

.. function:: set_defport(port)

    Set the default port

    :param port: the new default port
    :type port: int or None
    :returns: the previous default port
    :rtype: int or None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a port that is not between 1 and 65535 (other than -1)

This function sets the default port for new connections.
If ``None`` is passed (or -1), environment variables will be used
in future connections. It returns the previous setting.

get/set_defopt -- default connection options
--------------------------------------------

.. function:: get_defopt()

    Get the default connection options

    :returns: the current default connection options
    :rtype: str, bytes or None
    :raises TypeError: too many arguments

This function returns the current default connection options,
or ``None`` if the environment variables should be used.

.. function:: set_defopt(options)

    Set the default connection options

    :param options: the new default connection options
    :type options: str, bytes or None
    :returns: the previous default connection options
    :rtype: str, bytes or None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a value containing NUL characters

This function sets the default connection options for new connections.
If ``None`` is passed, environment variables will be used
in future connections. It returns the previous setting.

get/set_defbase -- default database name
----------------------------------------

.. function:: get_defbase()

    Get the default database name

    :returns: the current default database name
    :rtype: str, bytes or None
    :raises TypeError: too many arguments

This function returns the current default database name,
or ``None`` if the environment variables should be used.

.. function:: set_defbase(base)

    Set the default database name

    :param base: the new default database name
    :type base: str, bytes or None
    :returns: the previous default database name
    :rtype: str, bytes or None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a value containing NUL characters

This function sets the default database name for new connections.
If ``None`` is passed, environment variables will be used
in future connections. It returns the previous setting.

get/set_defuser -- default database user
----------------------------------------

.. function:: get_defuser()

    Get the default database user

    :returns: the current default database user
    :rtype: str, bytes or None
    :raises TypeError: too many arguments

This function returns the current default database user,
or ``None`` if the environment variables should be used.

.. function:: set_defuser(user)

    Set the default database user

    :param user: the new default database user
    :type user: str, bytes or None
    :returns: the previous default database user
    :rtype: str, bytes or None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a value containing NUL characters

This function sets the default database user for new connections.
If ``None`` is passed, environment variables will be used
in future connections. It returns the previous setting.

set_defpasswd -- default database password
------------------------------------------

.. function:: set_defpasswd(passwd)

    Set the default database password

    :param passwd: the new default database password
    :type passwd: str, bytes or None
    :rtype: None
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: a value containing NUL characters

This function sets the default database password for new connections.
If ``None`` is passed, environment variables will be used in future
connections. For security reasons, there is no function to get the
default password, and the previous password is not returned.

escape_string -- escape a string for use within SQL
---------------------------------------------------

.. function:: escape_string(string)

    Escape a string for use within SQL

    :param string: the string that is to be escaped
    :type string: str or bytes
    :returns: the escaped string
    :rtype: str or bytes
    :raises TypeError: bad argument type, or too many arguments
    :raises ValueError: the string contains NUL characters
    :raises UnicodeEncodeError: a str that is not plain ASCII

This function escapes a string for use within an SQL command.
This is useful when inserting data values as literal constants
in SQL commands. Certain characters (such as quotes and backslashes)
must be escaped to prevent them from being interpreted specially
by the SQL parser. :func:`escape_string` performs this operation.
The return value has the same type as the given *string*. Since there is
no connection and therefore no client encoding, a ``str`` must be plain
ASCII, otherwise a :exc:`UnicodeEncodeError` is raised, while ``bytes``
are escaped without encoding. Note that there is also a :class:`Connection`
method with the same name which takes connection properties such as the
client encoding into account (it is documented with the :class:`DB`
wrapper, see :meth:`DB.escape_string`), so you should normally use that
method.

.. note::

    It is especially important to do proper escaping when
    handling strings that were received from an untrustworthy source.
    Otherwise there is a security risk: you are vulnerable to "SQL injection"
    attacks wherein unwanted SQL commands are fed to your database.

Example (using the connection method, which also handles non-ASCII text)::

    name = input("Name? ")
    phone = con.query("select phone from employees"
                      f" where name='{con.escape_string(name)}'"
                      ).singlescalar()

escape_bytea -- escape binary data for use within SQL
-----------------------------------------------------

.. function:: escape_bytea(datastring)

    escape binary data for use within SQL as type ``bytea``

    :param datastring: the binary data that is to be escaped
    :type datastring: bytes or str
    :returns: the escaped string
    :rtype: bytes or str
    :raises TypeError: bad argument type, or too many arguments
    :raises UnicodeEncodeError: a str that is not plain ASCII

Escapes binary data for use within an SQL command with the type ``bytea``.
The return value will have the same type as the given *datastring*.
A *datastring* given as ``str`` must be plain ASCII.
As with :func:`escape_string`, this is only used when inserting data directly
into an SQL command string.

Note that there is also a :class:`Connection` method with the same name
which takes connection properties into account (see :meth:`DB.escape_bytea`).

Example::

    picture = open('garfield.gif', 'rb').read()
    escaped = escape_bytea(picture).decode('ascii')
    con.query(f"update pictures set img='{escaped}'"
              " where name='Garfield'")

unescape_bytea -- unescape data that has been retrieved as text
---------------------------------------------------------------

.. function:: unescape_bytea(string)

    Unescape ``bytea`` data that has been retrieved as text

    :param string: the ``bytea`` string that has been retrieved as text
    :type string: str or bytes
    :returns: byte string containing the binary data
    :rtype: bytes
    :raises TypeError: bad argument type, or too many arguments
    :raises UnicodeEncodeError: a str that is not plain ASCII

Converts an escaped string representation of binary data stored as ``bytea``
into the raw byte string representing the binary data  -- this is the reverse
of :func:`escape_bytea`.  Since the :class:`Query` results will already
return unescaped byte strings, you normally don't have to use this method.

Note that there is also a :class:`DB` method with the same name
which does exactly the same.

get/set_decimal -- decimal type to be used for numeric values
-------------------------------------------------------------

.. function:: get_decimal()

    Get the decimal type to be used for numeric values

    :returns: the Python class used for PostgreSQL numeric values
    :rtype: class or None

This function returns the Python class that is used by PyGreSQL to hold
PostgreSQL numeric values. The default class is :class:`decimal.Decimal`.
If ``None`` is returned, numeric values are returned as :class:`float`.

.. function:: set_decimal(cls)

    Set a decimal type to be used for numeric values

    :param cls: the Python class to be used for PostgreSQL numeric values
    :type cls: class or None
    :raises TypeError: the argument is neither callable nor None

This function can be used to specify the Python class that shall
be used by PyGreSQL to hold PostgreSQL numeric values. Instead of a class,
you can also pass any callable taking the text representation of the
value as argument. The default class is :class:`decimal.Decimal`.
If ``None`` is passed, numeric values are returned as :class:`float`,
and :func:`get_decimal` returns ``None``.

get/set_decimal_point -- decimal mark used for monetary values
--------------------------------------------------------------

.. function:: get_decimal_point()

    Get the decimal mark used for monetary values

    :returns: string with one character representing the decimal mark
    :rtype: str or None

This function returns the decimal mark used by PyGreSQL to interpret
PostgreSQL monetary values when converting them to decimal numbers.
The default setting is ``'.'`` as a decimal point. This setting is not
adapted automatically to the locale used by PostgreSQL, but you can use
:func:`set_decimal_point` to set a different decimal mark manually.  A return
value of ``None`` means monetary values are not interpreted as decimal
numbers, but returned as strings including the formatting and currency.

.. versionadded:: 4.1.1

.. function:: set_decimal_point(string)

    Specify which decimal mark is used for interpreting monetary values

    :param string: string with one character representing the decimal mark
    :type string: str or None
    :raises TypeError: the argument is not a supported decimal mark

This function can be used to specify the decimal mark used by PyGreSQL
to interpret PostgreSQL monetary values. The default value is ``'.'`` as
a decimal point. This value is not adapted automatically to the locale
used by PostgreSQL, so if you are dealing with a database set to a
locale that uses a ``','`` instead of ``'.'`` as the decimal point,
then you need to call ``set_decimal_point(',')`` to have PyGreSQL interpret
monetary values correctly. If you don't want money values to be converted
to decimal numbers, then you can call ``set_decimal_point(None)``, which will
cause PyGreSQL to return monetary values as strings including their
formatting and currency. Supported decimal marks are the characters
``.``, ``,``, ``;``, ``:``, ``'``, ``*``, ``/``, ``_``, ``|``, the backtick
and the space character.

.. versionadded:: 4.1.1

get/set_bool -- whether boolean values are returned as bool objects
-------------------------------------------------------------------

.. function:: get_bool()

    Check whether boolean values are returned as bool objects

    :returns: whether or not bool objects will be returned
    :rtype: bool

This function checks whether PyGreSQL returns PostgreSQL boolean
values converted to Python bool objects, or as ``'f'`` and ``'t'``
strings which are the values used internally by PostgreSQL.  By default,
conversion to bool objects is activated, but you can disable this with
the :func:`set_bool` function.

.. versionadded:: 4.2

.. function:: set_bool(on)

    Set whether boolean values are returned as bool objects

    :param on: whether or not bool objects shall be returned

This function can be used to specify whether PyGreSQL shall return
PostgreSQL boolean values converted to Python bool objects, or as
``'f'`` and ``'t'`` strings which are the values used internally by
PostgreSQL.  By default, conversion to bool objects is activated,
but you can disable this by calling ``set_bool(False)``.

.. versionadded:: 4.2

.. versionchanged:: 5.0
    Boolean values had been returned as string by default in earlier versions.

get/set_array -- whether arrays are returned as list objects
------------------------------------------------------------

.. function:: get_array()

    Check whether arrays are returned as list objects

    :returns: whether or not list objects will be returned
    :rtype: bool

This function checks whether PyGreSQL returns PostgreSQL arrays converted
to Python list objects, or simply as text in the internal special output
syntax of PostgreSQL.  By default, conversion to list objects is activated,
but you can disable this with the :func:`set_array` function.

.. versionadded:: 5.0

.. function:: set_array(on)

    Set whether arrays are returned as list objects

    :param on: whether or not list objects shall be returned

This function can be used to specify whether PyGreSQL shall return PostgreSQL
arrays converted to Python list objects, or simply as text in the internal
special output syntax of PostgreSQL.  By default, conversion to list objects
is activated, but you can disable this by calling ``set_array(False)``.

.. versionadded:: 5.0

.. versionchanged:: 5.0
    Arrays had been always returned as text strings in earlier versions.

get/set_bytea_escaped -- whether bytea data is returned escaped
---------------------------------------------------------------

.. function:: get_bytea_escaped()

    Check whether bytea values are returned as escaped strings

    :returns: whether or not bytea objects will be returned escaped
    :rtype: bool

This function checks whether PyGreSQL returns PostgreSQL ``bytea`` values in
escaped form or in unescaped form as byte strings.  By default, bytea values
will be returned unescaped as byte strings, but you can change this with the
:func:`set_bytea_escaped` function.

.. versionadded:: 5.0

.. function:: set_bytea_escaped(on)

    Set whether bytea values are returned as escaped strings

    :param on: whether or not bytea objects shall be returned escaped

This function can be used to specify whether PyGreSQL shall return
PostgreSQL ``bytea`` values in escaped form or in unescaped form as byte
strings.  By default, bytea values will be returned unescaped as byte
strings, but you can change this by calling ``set_bytea_escaped(True)``.

.. versionadded:: 5.0

.. versionchanged:: 5.0
    Bytea data had been returned in escaped form by default in earlier
    versions.

get/set_jsondecode -- decoding JSON format
------------------------------------------

.. function:: get_jsondecode()

    Get the function that deserializes JSON formatted strings

This returns the function used by PyGreSQL to construct Python objects
from JSON formatted strings.

.. function:: set_jsondecode(func)

    Set a function that will deserialize JSON formatted strings

    :param func: the function to be used for deserializing JSON strings
    :raises TypeError: the argument is neither callable nor None

You can use this if you do not want to deserialize JSON strings coming
in from the database, or if you want to use a different function than the
standard function :func:`json.loads` or if you want to use it with parameters
different from the default ones.  If you set this function to *None*, then
the automatic deserialization of JSON strings will be deactivated.
The function gets passed ``bytes`` instead of a ``str`` if the JSON text
cannot be decoded with the client encoding (e.g. non-ASCII text with
the client encoding ``SQL_ASCII``), so it should accept both types
like :func:`json.loads` does.

.. versionadded:: 5.0

.. versionchanged:: 5.0
    JSON data had been always returned as text strings in earlier versions.

get/set_datestyle -- assume a fixed date style
----------------------------------------------

.. function:: get_datestyle()

    Get the assumed date style for typecasting

This returns the PostgreSQL date style that is silently assumed when
typecasting dates or *None* if no fixed date style is assumed, in which case
the date style is requested from the database when necessary (this is the
default).  Note that this method will *not* get the date style that is
currently set in the session or in the database.  You can get the current
setting with the methods :meth:`DB.get_parameter` and
:meth:`Connection.parameter`.  You can also get the date format corresponding
to the current date style by calling :meth:`Connection.date_format`.

.. versionadded:: 5.0

.. function:: set_datestyle(datestyle)

    Set a fixed date style that shall be assumed when typecasting

    :param str datestyle: the date style that shall be assumed,
      or *None* if no fixed date style shall be assumed

PyGreSQL is able to automatically pick up the right date style for typecasting
date values from the database, even if you change it for the current session
with a ``SET DateStyle`` command.  This happens very efficiently without
an additional database request being involved.  If you still want to have
PyGreSQL always assume a fixed date style instead, then you can set one with
this function.  Note that calling this function will *not* alter the date
style of the database or the current session.  You can do that by calling
the method :meth:`DB.set_parameter` instead.  Date styles that are not
recognized are handled like the ISO date style.

.. versionadded:: 5.0

get/set_typecast -- custom typecasting
--------------------------------------

PyGreSQL uses typecast functions to cast the raw data coming from the
database to Python objects suitable for the particular database type.
These functions take a single string argument that represents the data
to be cast and must return the cast value.

PyGreSQL provides through its C extension module basic typecast functions
for the common database types, but if you want to add more typecast functions,
you can set these using the following functions.

.. method:: get_typecast(typ)

    Get the global cast function for the given database type

    :param str typ: PostgreSQL type name
    :returns: the typecast function for the specified type
    :rtype: function or None

.. versionadded:: 5.0

.. method:: set_typecast(typ, cast)

    Set a global typecast function for the given database type(s)

    :param typ: PostgreSQL type name or list of type names
    :type typ: str or list
    :param cast: the typecast function to be set for the specified type(s),
        or ``None`` to remove the typecast function for the type(s)
    :type cast: callable or None
    :raises TypeError: the typecast function is not callable

The typecast function must take one string object as argument and return a
Python object into which the PostgreSQL type shall be cast.  If the function
takes another parameter named *connection*, then the current database
connection (the low-level :class:`Connection`) will also be passed to the
typecast function.  This may sometimes be necessary to look up certain
database settings.

.. versionadded:: 5.0

Note that database connections cache types and their cast functions using
connection specific :class:`DbTypes` objects.  You can also get, set and
reset typecast functions on the connection level using the methods
:meth:`DbTypes.get_typecast`, :meth:`DbTypes.set_typecast` and
:meth:`DbTypes.reset_typecast` of the :attr:`DB.dbtypes` object.  This will
not affect other connections or future connections.  In order to be sure
a global change is picked up by a running connection, you must call
:meth:`DbTypes.reset_typecast` on the :attr:`DB.dbtypes` object
(:meth:`DB.reopen` keeps the typecasts of the connection).

Also note that the typecasting for all of the basic types happens already
in the C extension module.  The typecast functions that can be set with
the above methods are only called for the types that are not already
supported by the C extension module.

cast_array/record -- fast parsers for arrays and records
--------------------------------------------------------

PostgreSQL returns arrays and records (composite types) using a special output
syntax with several quirks that cannot easily and quickly be parsed in Python.
Therefore the C extension module provides two fast parsers that allow quickly
turning these text representations into Python objects: Arrays will be
converted to Python lists, and records to Python tuples.  These fast parsers
are used automatically by PyGreSQL in order to return arrays and records from
database queries as lists and tuples, so you normally don't need to call them
directly.  You may only need them for typecasting arrays of data types that
are not supported by default by PyGreSQL.

.. function::  cast_array(string, [cast], [delim])

    Cast a string representing a PostgreSQL array to a Python list

    :param string: the string with the text representation of the array
    :type string: str or bytes
    :param cast: a typecast function for the elements of the array
    :type cast: callable or None
    :param delim: delimiter character between adjacent elements
        (a single byte)
    :type delim: bytes
    :returns: a list representing the PostgreSQL array in Python
    :rtype: list
    :raises TypeError: invalid argument types
    :raises ValueError: error in the syntax of the given array

This function takes a *string* containing the text representation of a
PostgreSQL array (which may look like ``'{{1,2}{3,4}}'`` for a two-dimensional
array), a typecast function *cast* that is called for every element, and
an optional delimiter character *delim* (usually a comma), and returns a
Python list representing the array (which may be nested like
``[[1, 2], [3, 4]]`` in this example).  The cast function must take a single
argument which will be the text representation of the element and must output
the corresponding Python object that shall be put into the list.  If you don't
pass a cast function or set it to *None*, then unprocessed text strings will
be returned as elements of the array.  If you don't pass a delimiter character,
then a comma will be used by default.  The delimiter must be passed as
``bytes``, e.g. ``b';'``.  If *string* is passed as ``bytes``,
the elements are decoded as ASCII where possible and passed as ``bytes``
otherwise.

.. versionadded:: 5.0

.. function::  cast_record(string, [cast], [delim])

    Cast a string representing a PostgreSQL record to a Python tuple

    :param string: the string with the text representation of the record
    :type string: str or bytes
    :param cast: typecast function(s) for the elements of the record
    :type cast: callable, list or tuple of callables, or None
    :param delim: delimiter character between adjacent elements
        (a single byte)
    :type delim: bytes
    :returns: a tuple representing the PostgreSQL record in Python
    :rtype: tuple
    :raises TypeError: invalid argument types
    :raises ValueError: error in the syntax of the given record

This function takes a *string* containing the text representation of a
PostgreSQL record (which may look like ``'(1,a,2,b)'`` for a record composed
of four fields), a typecast function *cast* that is called for every element,
or a list or tuple of such functions corresponding to the individual fields
of the record, and an optional delimiter character *delim* (usually a comma),
and returns a Python tuple representing the record (which may be inhomogeneous
like ``(1, 'a', 2, 'b')`` in this example).  The cast function(s) must take a
single argument which will be the text representation of the element and must
output the corresponding Python object that shall be put into the tuple.  If
you don't pass cast function(s) or pass *None* instead, then unprocessed text
strings will be returned as elements of the tuple.  If you don't pass a
delimiter character, then a comma will be used by default.  The delimiter
must be passed as ``bytes``, e.g. ``b';'``.  If *string* is passed as
``bytes``, the elements are decoded as ASCII where possible and
passed as ``bytes`` otherwise.

.. versionadded:: 5.0

Note that besides using parentheses instead of braces, there are other subtle
differences in escaping special characters and NULL values between the syntax
used for arrays and the one used for composite types, which these functions
take into account.

.. function::  cast_hstore(string)

    Cast a string representing a PostgreSQL hstore to a Python dictionary

    :param string: the string with the text representation of the hstore
    :type string: str or bytes
    :returns: a dictionary representing the PostgreSQL hstore in Python
    :rtype: dict
    :raises TypeError: invalid argument type
    :raises ValueError: error in the syntax of the given hstore

This function takes a *string* containing the text representation of a
PostgreSQL hstore (which may look like ``'a=>1, b=>NULL'``) and returns
a Python dictionary with the keys and values as strings and NULL values
as ``None`` (``{'a': '1', 'b': None}`` in this example).  If *string* is
passed as ``bytes``, the keys and values are decoded as ASCII where possible
and passed as ``bytes`` otherwise.

.. versionadded:: 5.0

Type helpers
------------

The module provides the following type helper functions.  You can wrap
parameters with these functions when passing them to :meth:`DB.query`
or :meth:`DB.query_formatted` in order to give PyGreSQL a hint about the
type of the parameters, if it cannot be derived from the context.

.. function:: Bytea(bytes)

    A wrapper for holding a bytea value

.. versionadded:: 5.0

Plain ``bytes`` are raw text in the client encoding, so binary data must
be wrapped with this function, unless the type ``bytea`` is known, e.g. for
``bytea`` columns in :meth:`DB.insert` or when passed with the *types*
parameter of :meth:`DB.query_formatted`.

.. versionchanged:: 6.3
    Wrapped values are now sent as binary data of type ``bytea`` in the
    query methods, and written as ``bytea`` by
    :meth:`Connection.inserttable`. Before, they were passed as text like
    plain ``bytes`` by the query methods of the connection.

.. function:: Hstore(dict)

    A wrapper for holding an hstore dictionary

.. versionadded:: 5.0

.. function:: Json(obj)

    A wrapper for holding an object serializable to JSON

.. versionadded:: 5.0

The following additional type helper is only meaningful when used with
:meth:`DB.query_formatted`.  It marks a parameter as text that shall be
literally included into the SQL.  This is useful for passing table names
for instance.

.. function:: Literal(sql)

    A wrapper for holding a literal SQL string

.. versionadded:: 5.0


Module constants
----------------

Some constants are defined in the module dictionary.
They are intended to be used as parameters for method calls
or to check return values.
You should refer to the libpq description in the PostgreSQL user manual
for more information about them. These constants are:

.. data:: version
.. data:: __version__

    constants that give the current version

.. data:: INV_READ
.. data:: INV_WRITE

    large objects access modes,
    used by :meth:`Connection.locreate` and :meth:`LargeObject.open`

.. data:: POLLING_OK
.. data:: POLLING_FAILED
.. data:: POLLING_READING
.. data:: POLLING_WRITING

    polling states, returned by :meth:`Connection.poll`

.. data:: SEEK_SET
.. data:: SEEK_CUR
.. data:: SEEK_END

    positional flags, used by :meth:`LargeObject.seek`

.. data:: TRANS_IDLE
.. data:: TRANS_ACTIVE
.. data:: TRANS_INTRANS
.. data:: TRANS_INERROR
.. data:: TRANS_UNKNOWN

    transaction states, returned by :meth:`Connection.transaction`

.. data:: RESULT_EMPTY
.. data:: RESULT_DML
.. data:: RESULT_DDL
.. data:: RESULT_DQL

    result types of the source object used internally by :mod:`pgdb`

Exceptions
----------

The :mod:`pg` module defines the exceptions required by the DB-API 2.0
standard (see :pep:`249`) and a few more specific ones. They are the same
classes that are used by the :mod:`pgdb` module.

.. exception:: Warning

    Exception for important warnings, defined for compatibility with the
    DB-API 2.0. It is currently not raised by the :mod:`pg` module.

.. exception:: Error

    Exception that is the base class of all other error exceptions. You can
    use this to catch all errors with one single except statement.
    Warnings are not considered errors and thus do not use this class as base.

.. exception:: InterfaceError

    Exception raised for errors that are related to the database interface
    rather than the database itself, e.g. when a connection is used while it
    is busy with another command.

.. exception:: DatabaseError

    Exception raised for errors that are related to the database.
    This is the base class of the following exceptions.

    .. attribute:: sqlstate

        The ``SQLSTATE`` error code of the error as a string, or ``None``
        if the error was not reported by the server.

    When the server reports an error, the class of the exception raised
    is determined by its ``SQLSTATE`` error code.

.. exception:: DataError

    Exception raised for errors that are due to problems with the processed
    data like division by zero or numeric value out of range.

.. exception:: OperationalError

    Exception raised for errors that are related to the database's operation
    and not necessarily under the control of the programmer, e.g. when the
    connection could not be established, has been lost or closed, or a
    prepared statement does not exist.

.. exception:: InternalError

    Exception raised when the database encounters an internal error.

.. exception:: IntegrityError

    Exception raised when the relational integrity of the database is affected,
    e.g. a foreign key check fails.

.. exception:: ProgrammingError

    Exception raised for programming errors, e.g. table not found or already
    exists, or syntax error in the SQL statement.

.. exception:: NotSupportedError

    Exception raised in case a method or database API was used which is not
    supported by the database.

.. exception:: InvalidResultError

    Subclass of :exc:`DataError` raised when a database operation produced
    an invalid result, e.g. by the methods :meth:`Query.single`,
    :meth:`Query.singledict`, :meth:`Query.singlenamed` and
    :meth:`Query.singlescalar` if the result does not have exactly one row.

.. exception:: NoResultError

    Subclass of :exc:`InvalidResultError` raised by these methods if the
    result does not have any rows.

.. exception:: MultipleResultsError

    Subclass of :exc:`InvalidResultError` raised by these methods if the
    result has multiple rows.

.. exception:: ConnectError

    Subclass of :exc:`OperationalError` raised when a connection to the
    database cannot be established. For backward compatibility, it is also
    a subclass of :exc:`InternalError`, which was raised in this case before.
    Catch :exc:`OperationalError` (or :exc:`ConnectError`) in new code.

    .. versionadded:: 6.3
