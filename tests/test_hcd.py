# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import shutil
import tempfile
import unittest
from unittest import mock

import ccmlib.dse  # noqa: F401 registers the DSE cluster type
import ccmlib.hcd  # noqa: F401 registers the HCD cluster type
from ccmlib import common, extension
from ccmlib.common import ArgumentError
from ccmlib.hcd.hcd_cluster import HcdCluster, resolve_hcd_home, get_hcd_version, HCD_BUILD_OUTPUT_DIR
from ccmlib.hcd.hcd_node import HcdNode
from ccmlib.version import LooseVersion

from . import ccmtest


def _touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        f.write('')


def _make_hcd_distribution(root, version='2.0.9-SNAPSHOT', dse_db=True):
    """ Creates the skeleton of a packaged HCD distribution, i.e. what `./mvnw verify` produces """
    _touch(os.path.join(root, 'bin', 'hcd'))
    _touch(os.path.join(root, 'lib', 'hcd-core-%s.jar' % version))
    _touch(os.path.join(root, 'resources', 'hcd', 'conf', 'hcd.yaml'))
    _touch(os.path.join(root, 'resources', 'cassandra', 'conf', 'cassandra.yaml'))
    _touch(os.path.join(root, 'resources', 'cassandra', 'bin', 'cassandra'))
    if dse_db:
        _touch(os.path.join(root, 'resources', 'cassandra', 'lib', 'dse-db-5.0.7.0-abcdef.jar'))
    return root


class TestHcdLayout(ccmtest.Tester):

    def setUp(self):
        super(TestHcdLayout, self).setUp()
        self.tmp = tempfile.mkdtemp(prefix='ccm-hcd-layout-')

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        super(TestHcdLayout, self).tearDown()

    def _packaged_dist(self):
        return _make_hcd_distribution(os.path.join(self.tmp, 'hcd-2.0.9-SNAPSHOT'))

    def _built_source_tree(self):
        """ HCD source repository root: has its own bin/hcd and a (source) resources/cassandra/conf, plus the build output """
        root = os.path.join(self.tmp, 'hcd-repo')
        _touch(os.path.join(root, 'bin', 'hcd'))
        _touch(os.path.join(root, 'resources', 'cassandra', 'conf', 'cassandra.yaml'))
        _touch(os.path.join(root, 'build', 'hcd-core-1.2.4-SNAPSHOT.jar'))
        _touch(os.path.join(root, 'build', 'hcd-core-2.0.9-SNAPSHOT.jar'))
        # the build output is a symlink to a versioned directory, as produced by the maven assembly
        real = _make_hcd_distribution(os.path.join(root, 'distribution', 'hcd', 'target', 'hcd-bin', 'hcd-2.0.9-SNAPSHOT'))
        os.symlink(real, os.path.join(root, HCD_BUILD_OUTPUT_DIR))
        return root, real

    def test_resolve_packaged_distribution(self):
        dist = self._packaged_dist()
        self.assertEqual(resolve_hcd_home(dist), dist)

    def test_resolve_built_source_tree(self):
        root, real = self._built_source_tree()
        self.assertEqual(resolve_hcd_home(root), os.path.realpath(real))

    def test_resolve_built_output_dir_directly(self):
        root, real = self._built_source_tree()
        built = os.path.join(root, HCD_BUILD_OUTPUT_DIR)
        self.assertEqual(resolve_hcd_home(built), built)

    def test_resolve_unbuilt_source_tree_fails_explicitly(self):
        root = os.path.join(self.tmp, 'hcd-repo')
        _touch(os.path.join(root, 'bin', 'hcd'))
        _touch(os.path.join(root, 'build', 'hcd-core-2.0.9-SNAPSHOT.jar'))
        with self.assertRaises(ArgumentError) as ctx:
            resolve_hcd_home(root)
        self.assertIn('build HCD first', str(ctx.exception))

    def test_resolve_not_hcd_fails_explicitly(self):
        with self.assertRaises(ArgumentError):
            resolve_hcd_home(self.tmp)
        with self.assertRaises(ArgumentError):
            resolve_hcd_home(None)

    def test_cluster_class_detection(self):
        dist = self._packaged_dist()
        root, _ = self._built_source_tree()
        self.assertIs(extension.get_cluster_class(dist), HcdCluster)
        self.assertIs(extension.get_cluster_class(root), HcdCluster)

    def test_validate_install_dir(self):
        dist = self._packaged_dist()
        root, _ = self._built_source_tree()
        common.validate_install_dir(dist)
        common.validate_install_dir(root)

    def test_conf_dir_is_the_one_of_the_distribution(self):
        root, real = self._built_source_tree()
        self.assertEqual(HcdCluster.getConfDir(root), os.path.join(os.path.realpath(real), 'resources', 'cassandra', 'conf'))

    def test_hcd_version_from_distribution_jar(self):
        dist = self._packaged_dist()
        self.assertEqual(get_hcd_version(dist), '2.0.9')
        self.assertEqual(HcdNode.get_version_from_build(dist), LooseVersion('2.0.9'))

    def test_hcd_version_ignores_stale_jars_outside_of_the_distribution(self):
        # `build/` of a source tree holds jars of unrelated HCD versions, they must not be picked up
        root, _ = self._built_source_tree()
        self.assertEqual(get_hcd_version(root), '2.0.9')


    def test_nodes_get_the_cassandra_version_not_the_product_version(self):
        # the product version (2.0.9) would make nodes behave like Cassandra < 2.1 (log4j instead of logback)
        dist = self._packaged_dist()
        cluster = HcdCluster.__new__(HcdCluster)
        cluster._Cluster__install_dir = dist
        cluster._cassandra_version = None
        with mock.patch('ccmlib.hcd.hcd_cluster.get_hcd_cassandra_version', return_value=LooseVersion('5.0.7.0')) as m:
            self.assertEqual(cluster._node_cassandra_version(), LooseVersion('5.0.7.0'))
            m.assert_called_once_with(dist)
        self.assertEqual(cluster._cassandra_version, LooseVersion('5.0.7.0'))


@unittest.skipUnless(os.environ.get('CCM_TEST_HCD_DIR'),
                     'set CCM_TEST_HCD_DIR to a built HCD (distribution or source tree) to run this test')
class TestHcdBuild(ccmtest.Tester):
    """ Runs against a real, locally built HCD """

    def test_versions_of_a_real_build(self):
        hcd_dir = os.environ['CCM_TEST_HCD_DIR']
        self.assertIs(extension.get_cluster_class(hcd_dir), HcdCluster)
        self.assertRegex(str(HcdNode.get_version_from_build(hcd_dir)), r'^\d+\.\d+')
        # the version reported by the HCD itself, i.e. the base Cassandra version
        self.assertGreaterEqual(HcdNode.get_version_from_build(hcd_dir, cassandra=True), LooseVersion('4.0'))
