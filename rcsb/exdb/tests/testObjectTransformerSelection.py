##
# File:    testObjectTransformerSelection.py
# Date:    14-Dec-2026
#
# Offline unit tests (no MongoDB) for ObjectTransformer.doTransform() selection handling.
#
# Updates:
#
##

__docformat__ = "google en"
__license__ = "Apache 2.0"

import unittest
from unittest import mock

from rcsb.exdb.utils.ObjectTransformer import ObjectTransformer

MODULE = "rcsb.exdb.utils.ObjectTransformer"


class ObjectTransformerSelectionTests(unittest.TestCase):
    def setUp(self):
        self.__databaseName = "pdbx_core"
        self.__collectionName = "pdbx_core_entry"
        self.__updateId = "2026_50"

    def __makeConn(self, exitError=None):
        conn = mock.MagicMock()
        conn.__enter__.return_value = mock.Mock(name="client")
        if exitError is not None:
            conn.__exit__.side_effect = exitError
        else:
            conn.__exit__.return_value = False
        return conn

    def __runTransform(self, mgMock, connectionSideEffect=None, **kwargs):
        obTr = ObjectTransformer(None)
        with mock.patch(f"{MODULE}.Connection") as connMock, mock.patch(f"{MODULE}.MongoDbUtil", return_value=mgMock):
            if connectionSideEffect is not None:
                connMock.side_effect = connectionSideEffect
            else:
                connMock.return_value = self.__makeConn()
            ok = obTr.doTransform(databaseName=self.__databaseName, collectionName=self.__collectionName, updateId=self.__updateId, **kwargs)
        return ok, obTr, connMock

    def __assertStatus(self, obTr, statusFlag):
        statusL = obTr.getLoadStatus()
        self.assertEqual(len(statusL), 1)
        self.assertEqual(statusL[0]["update_status_flag"], statusFlag)
        self.assertEqual(statusL[0]["update_id"], self.__updateId)
        self.assertEqual(statusL[0]["database_name"], self.__databaseName)
        self.assertEqual(statusL[0]["object_name"], self.__collectionName)

    def testAbsentCollection(self):
        """An absent collection fails doTransform() and records status N without opening a second connection."""
        for fetchLimit in (None, 2):
            with self.subTest(fetchLimit=fetchLimit):
                mgMock = mock.MagicMock()
                mgMock.collectionExists.return_value = False
                ok, obTr, connMock = self.__runTransform(mgMock, fetchLimit=fetchLimit)
                self.assertIs(ok, False)
                self.assertEqual(connMock.call_count, 1)
                mgMock.fetch.assert_not_called()
                mgMock.fetchOne.assert_not_called()
                mgMock.replace.assert_not_called()
                self.__assertStatus(obTr, "N")

    def testSelectionException(self):
        """Exceptions during selection (including connection exit) fail doTransform() and record status N."""
        with self.subTest(phase="connection_init"):
            mgMock = mock.MagicMock()
            ok, obTr, connMock = self.__runTransform(mgMock, connectionSideEffect=RuntimeError("no server"), fetchLimit=2)
            self.assertIs(ok, False)
            self.assertEqual(connMock.call_count, 1)
            mgMock.fetchOne.assert_not_called()
            mgMock.replace.assert_not_called()
            self.__assertStatus(obTr, "N")

        for method in ("collectionExists", "fetch"):
            with self.subTest(method=method):
                mgMock = mock.MagicMock()
                mgMock.collectionExists.return_value = True
                mgMock.count.return_value = 1
                getattr(mgMock, method).side_effect = RuntimeError("lost connection")
                ok, obTr, connMock = self.__runTransform(mgMock, fetchLimit=2)
                self.assertIs(ok, False)
                self.assertEqual(connMock.call_count, 1)
                mgMock.fetchOne.assert_not_called()
                mgMock.replace.assert_not_called()
                self.__assertStatus(obTr, "N")

        with self.subTest(phase="connection_exit_after_fetch"):
            mgMock = mock.MagicMock()
            mgMock.collectionExists.return_value = True
            mgMock.count.return_value = 1
            mgMock.fetch.return_value = [{"_id": 0}]
            mgMock.fetchOne.return_value = {"_id": 0, "rcsb_id": "1ABC"}
            mgMock.replace.return_value = 1
            conns = [self.__makeConn(exitError=RuntimeError("close failed")), self.__makeConn()]
            ok, obTr, connMock = self.__runTransform(mgMock, connectionSideEffect=conns)
            self.assertIs(ok, False)
            self.assertEqual(connMock.call_count, 1)
            mgMock.fetchOne.assert_not_called()
            mgMock.replace.assert_not_called()
            self.__assertStatus(obTr, "N")

    def testFetchFailure(self):
        """A None result from MongoDbUtil.fetch() fails doTransform() and records status N."""
        for fetchLimit in (None, 2):
            with self.subTest(fetchLimit=fetchLimit):
                mgMock = mock.MagicMock()
                mgMock.collectionExists.return_value = True
                mgMock.count.return_value = 1
                mgMock.fetch.return_value = None
                ok, obTr, connMock = self.__runTransform(mgMock, fetchLimit=fetchLimit)
                self.assertIs(ok, False)
                self.assertEqual(connMock.call_count, 1)
                mgMock.fetchOne.assert_not_called()
                mgMock.replace.assert_not_called()
                self.__assertStatus(obTr, "N")

    def testEmptySelection(self):
        """An empty collection or empty filtered selection succeeds with status Y and performs no writes."""
        cases = [
            (0, None, {}),
            (5, {"rcsb_id": "NONE"}, {"rcsb_id": "NONE"}),
        ]
        for docCount, selectionQuery, expectedQuery in cases:
            for fetchLimit in (None, 2):
                with self.subTest(docCount=docCount, selectionQuery=selectionQuery, fetchLimit=fetchLimit):
                    mgMock = mock.MagicMock()
                    mgMock.collectionExists.return_value = True
                    mgMock.count.return_value = docCount
                    mgMock.fetch.return_value = []
                    ok, obTr, _connMock = self.__runTransform(mgMock, selectionQuery=selectionQuery, fetchLimit=fetchLimit)
                    self.assertTrue(ok)
                    mgMock.fetch.assert_called_once_with(self.__databaseName, self.__collectionName, ["_id"], queryD=expectedQuery)
                    mgMock.fetchOne.assert_not_called()
                    mgMock.replace.assert_not_called()
                    self.__assertStatus(obTr, "Y")

    def testFetchLimit(self):
        """doTransform() processes all selected IDs when fetchLimit is omitted and slices when set."""
        replacedIds = []

        def _recordReplace(_db, _coll, doc, _query):
            replacedIds.append(doc["rcsb_id"])
            return 1

        for fetchLimit, expectedIds in ((None, ["ID0", "ID1", "ID2"]), (2, ["ID0", "ID1"])):
            with self.subTest(fetchLimit=fetchLimit):
                replacedIds.clear()
                mgMock = mock.MagicMock()
                mgMock.collectionExists.return_value = True
                mgMock.count.return_value = 3
                mgMock.fetch.return_value = [{"_id": 0}, {"_id": 1}, {"_id": 2}]
                mgMock.fetchOne.side_effect = lambda _db, _coll, _key, val: {"_id": val, "rcsb_id": f"ID{val}"}
                mgMock.replace.side_effect = _recordReplace
                ok, obTr, _connMock = self.__runTransform(mgMock, fetchLimit=fetchLimit)
                self.assertTrue(ok)
                self.assertEqual(replacedIds, expectedIds)
                self.__assertStatus(obTr, "Y")


if __name__ == "__main__":
    unittest.main()
