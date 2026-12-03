#!/bin/bash

install_dir=$1

rm -rf dolphindb && mkdir -p dolphindb/usr
cp -r DEBIAN dolphindb
cp -r $install_dir/* dolphindb/usr
dpkg-deb --build dolphindb
