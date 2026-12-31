#
# This file is part of daf_execute.
#
# Developed for the LSST Data Management System.
# LSST Data Management System
# Copyright 2008-2012 LSST Corporation.
# This product includes software developed by the
# LSST Project (http://www.lsst.org/).
# # This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the LSST License Statement and
# the GNU General Public License along with this program.  If not,
# see <http://www.lsstcorp.org/LegalNotices/>.
#

import os.path
import subprocess
import sys
import tempfile
import unittest
import unittest.mock

import lsst.utils.tests
from lsst.ctrl.execute.allocator import Allocator
from lsst.ctrl.execute.allocatorParser import AllocatorParser
from lsst.ctrl.execute.condorConfig import CondorConfig
from lsst.ctrl.execute.namedClassFactory import NamedClassFactory
from lsst.ctrl.execute.slurmPlugin import SlurmPlugin


def setup_module(module):
    lsst.utils.tests.init()


class SlurmPluginTest(lsst.utils.tests.TestCase):
    def test1(self):
        os.environ["SCRATCH"] = "/scratch/test1"
        sys.argv = [
            "test1",
            "test_platform",
            "-n",
            "64",
            "-c",
            "12",
            "-m",
            "00:30:00",
            "-q",
            "normal",
            "--nodeset",
            "DRP",
            "-O",
            "outlog",
            "-E",
            "errlog",
            "-v",
        ]

        al = AllocatorParser(sys.argv[0])
        args = al.getArgs()

        # create the plugin class
        schedulerName = "slurm"

        schedulerClass = NamedClassFactory.createClass("lsst.ctrl.execute." + schedulerName + "Plugin")

        p0 = os.path.join("tests/testfiles", "config_condorInfo.py")
        condor_info_file = p0

        self.config = CondorConfig()
        path = os.path.join("tests", "testfiles", "config_condor.py")
        self.config.load(path)
        self.assertEqual(self.config.platform.defaultRoot, "/usr")

        self.assertTrue(schedulerClass)
        self.assertTrue(args)
        self.assertTrue(self.config)
        self.assertTrue(condor_info_file)

        platform = "test1"
        configuration = CondorConfig()
        p1 = os.path.join("tests/testfiles", "config_execconfig.py")
        execConfigName = p1
        configuration.load(execConfigName)
        scheduler: Allocator = schedulerClass(platform, args, configuration, condor_info_file)
        self.assertTrue(scheduler)

        peakcpus = scheduler.getPeakcpus()
        peakmemory = scheduler.getPeakmemory()
        autocpus = scheduler.getAutoCPUs()
        minautocpus = scheduler.getMinAutoCPUs()
        cpus = scheduler.getCPUs()
        nodes = scheduler.getNodes()
        nodeset = scheduler.getNodeset()
        wallclock = scheduler.getWallClock()
        self.assertEqual(peakcpus, 120)
        self.assertEqual(peakmemory, 737280)
        self.assertEqual(autocpus, 16)
        self.assertEqual(minautocpus, 15)
        self.assertEqual(cpus, 12)
        self.assertEqual(nodes, 64)
        self.assertEqual(nodeset, "DRP")
        self.assertEqual(wallclock, "00:30:00")


class CountJobsTestCase(lsst.utils.tests.TestCase):
    """Test the number of jobs found with a replacement of squeue."""

    def count(self, script, *args):
        with tempfile.TemporaryDirectory() as root:
            filename = os.path.join(root, "squeue")
            with open(filename, "w") as fd:
                fd.write(f"#!/bin/sh\n{script}\n")
            os.chmod(filename, 0o755)
            path = os.pathsep.join([root, os.environ["PATH"]])
            with (
                unittest.mock.patch.dict(os.environ, PATH=path),
                unittest.mock.patch("lsst.ctrl.execute.slurmPlugin.time.sleep"),
            ):
                return SlurmPlugin.countSlurmJobs(*args)

    def testCount(self):
        self.assertEqual(self.count("echo 1; echo 2", "glide_user"), 2)
        self.assertEqual(self.count("true", "glide_user", "PD"), 0)
        # The number of options that squeue gets.
        script = 'for option in "$@"; do echo "$option"; done'
        self.assertEqual(self.count(script, "glide_user", "PD"), 3)

    def testFailure(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.count("exit 1", "glide_user", "PD")


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
