##
# File:    testPubChemResilience.py
# Author:  D. Piehl
# Date:    1-Dec-2026
#
# Offline tests (no MongoDB, no PubChem access) for the PubChem update's handling of failed fetches and retries:
#  - PubChemDataCacheProvider.updateMissing() tolerating a few failed fetches,
#  - PubChemDataCacheProvider.getRelatedMapping() with PubChem IDs that have no reference data,
#  - PubChemIndexCacheProvider skipping definitions searched without a match within skipUnmatchedHours.
#
# Updates:
#
##

__docformat__ = "google en"
__author__ = "Dennis Piehl"
__email__ = "dennis.piehl@rcsb.org"
__license__ = "Apache 2.0"

import datetime
import logging
import tempfile
import unittest
from unittest import mock

from rcsb.exdb.chemref.PubChemDataCacheProvider import PubChemDataCacheProvider
from rcsb.exdb.chemref.PubChemIndexCacheProvider import PubChemIndexCacheProvider

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]-%(module)s.%(funcName)s: %(message)s")
logger = logging.getLogger()


class PubChemResilienceTests(unittest.TestCase):
    def setUp(self):
        self.__tmpDir = tempfile.TemporaryDirectory()  # pylint: disable=consider-using-with
        self.__cachePath = self.__tmpDir.name

    def tearDown(self):
        self.__tmpDir.cleanup()

    def __updateMissing(self, idList, curIdList, loadResult, **kwargs):
        pcdcP = PubChemDataCacheProvider(None, self.__cachePath)
        with mock.patch.object(pcdcP, "getRefIdCodes", return_value=curIdList), mock.patch.object(pcdcP, "load", return_value=loadResult):
            return pcdcP.updateMissing(idList, **kwargs)

    def testUpdateMissingFailureTolerance(self):
        """A few failed fetches pass only within the allowance; the failed IDs are still returned."""
        idList = ["1", "2", "3"]
        # Default: any failure fails
        ok, failList = self.__updateMissing(idList, ["1"], (False, ["3"]))
        self.assertFalse(ok)
        self.assertEqual(failList, ["3"])
        # Within maxFailCount: success, one warning listing the failed IDs
        with self.assertLogs("rcsb.exdb.chemref.PubChemDataCacheProvider", level="WARNING") as cm:
            ok, failList = self.__updateMissing(idList, ["1"], (False, ["3"]), maxFailCount=1)
        self.assertTrue(ok)
        self.assertEqual(failList, ["3"])
        self.assertEqual(len(cm.output), 1)
        self.assertIn("'3'", cm.output[0])
        # Over maxFailCount: fails
        ok, _ = self.__updateMissing(idList, [], (False, ["2", "3"]), maxFailCount=1)
        self.assertFalse(ok)
        # maxFailFraction applies to the number of missing identifiers (100 here)
        idList = [str(ii) for ii in range(100)]
        ok, _ = self.__updateMissing(idList, [], (False, ["5", "7"]), maxFailCount=1, maxFailFraction=0.02)
        self.assertTrue(ok)
        ok, _ = self.__updateMissing(idList, [], (False, ["5", "7"]), maxFailCount=1, maxFailFraction=0.01)
        self.assertFalse(ok)
        # Nothing missing: nothing loaded
        ok, failList = self.__updateMissing(["1"], ["1"], (False, ["1"]))
        self.assertTrue(ok)
        self.assertEqual(failList, [])

    def testRelatedMappingMissingReferenceData(self):
        """A PubChem ID without reference data gets an empty mapping and doesn't stop the IDs after it."""
        refD = {
            "1": {"rcsb_id": "1", "cid": "1", "data": {"xrefs": {"ChEBI": ["CHEBI:1"]}}},
            "3": {"rcsb_id": "3", "cid": "3", "data": {"xrefs": {"CAS": ["50-00-0"]}}},
            "4": {"rcsb_id": "4", "cid": "4", "data": {"xrefs": []}},
        }
        pcdcP = PubChemDataCacheProvider(None, self.__cachePath)
        with mock.patch.object(pcdcP, "_PubChemDataCacheProvider__getReferenceData", return_value=refD):
            rD = pcdcP.getRelatedMapping(["1", "2", "3", "4"])
        self.assertEqual(rD, {"1": {"ChEBI": ["CHEBI:1"]}, "2": {}, "3": {"CAS": ["50-00-0"]}, "4": {}})

    def testSkipUnmatchedHours(self):
        """With skipUnmatchedHours, recently searched unmatched definitions count as done; without it, they don't."""
        searchIdxD = {"AAA|model-xyz": {"inchi-key": "KEY-A"}, "CCC|model-xyz": {"inchi-key": "KEY-C-NEW"}}
        matchD = {
            "AAA": {"rcsb_id": "AAA", "matched_ids": [{"source_index_name": "AAA|model-xyz", "source_inchikey": "KEY-A"}]},
            "BBB": {"rcsb_id": "BBB"},
            "CCC": {"rcsb_id": "CCC", "matched_ids": [{"source_index_name": "CCC|model-xyz", "source_inchikey": "KEY-C-OLD"}]},
        }
        selectL = []

        def getReferenceData(_databaseName, _collectionName, selectD=None, selectionList=None):
            _ = selectionList
            selectL.append(selectD)
            # Emulate the MongoDB selection: unmatched docs are returned only by the $or query
            return matchD if selectD and "$or" in selectD else {k: v for k, v in matchD.items() if "matched_ids" in v}

        pcicP = PubChemIndexCacheProvider(None, self.__cachePath)
        getMatchIndexIds = getattr(pcicP, "_PubChemIndexCacheProvider__getMatchIndexIds")
        with mock.patch.object(pcicP, "_PubChemIndexCacheProvider__getReferenceData", side_effect=getReferenceData):
            # Default: only unchanged matches count as done (CCC's InChIKey changed, BBB is unmatched)
            self.assertEqual(getMatchIndexIds(searchIdxD, updateUnmatched=True), ["AAA"])
            self.assertEqual(selectL[-1], {"matched_ids": {"$exists": True}})
            # skipUnmatchedHours: BBB (searched recently without a match) also counts as done
            self.assertEqual(getMatchIndexIds(searchIdxD, updateUnmatched=True, skipUnmatchedHours=24), ["AAA", "BBB"])
        orL = selectL[-1]["$or"]
        self.assertEqual(orL[0], {"matched_ids": {"$exists": True}})
        cutoff = orL[1]["rcsb_last_update"]["$gte"]
        expected = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)
        self.assertLess(abs((cutoff - expected).total_seconds()), 300)


def suiteResilience():
    suiteSelect = unittest.TestSuite()
    suiteSelect.addTest(PubChemResilienceTests("testUpdateMissingFailureTolerance"))
    suiteSelect.addTest(PubChemResilienceTests("testRelatedMappingMissingReferenceData"))
    suiteSelect.addTest(PubChemResilienceTests("testSkipUnmatchedHours"))
    return suiteSelect


if __name__ == "__main__":
    mySuite = suiteResilience()
    unittest.TextTestRunner(verbosity=2).run(mySuite)
