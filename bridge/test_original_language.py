import copy
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import original_language as repair
import webhook as bridge


class OriginalLanguageTests(unittest.TestCase):
    def setUp(self):
        self.item = {"Id": "movie", "Type": "Movie", "Path": "/library/Movie.strm",
                     "ProviderIds": {"Tmdb": "7"}, "MediaSources": [{"Path": "http://source/stream"}]}
        self.items, self.episodes = [self.item], []
        self.status = {"OriginalLanguageRepair": True, "ViewerActive": False, "Busy": False}
        self.config = {"AllowedLibraryRoots": ["/library"], "AllowedSourceOrigins": ["http://source"],
                       "PreferEnglishWithOriginalFallback": True}
        self.tmdb = Mock(return_value={"id": 7, "original_language": "ja"})
        self.post = Mock(side_effect=lambda path, body: {"ItemId": path.split("/")[2], **body})

    def get(self, path):
        if path == "/StrmMediaInfo/Status":
            return self.status
        if path == repair.PLUGIN:
            return self.config
        parameters = parse_qs(urlsplit(path).query)
        items = self.episodes if "ParentId" in parameters else self.items
        return {"Items": items, "TotalRecordCount": len(items)}

    def test_dry_run_does_not_mutate_and_applied_request_confirms_identity(self):
        for apply in (False, True):
            with self.subTest(apply=apply):
                result = repair.repair(self.get, self.post, self.tmdb, apply=apply)
                self.assertEqual(result["planned"], 1)
                self.assertEqual(result["repaired"], int(apply))
                self.assertEqual(self.post.call_count, int(apply))
        self.assertEqual(self.post.call_args.args[1]["SourceItemId"], "movie")
        self.assertEqual(self.post.call_args.args[1]["OriginalLanguage"], "ja")

    def test_series_uses_only_an_episode_with_the_matching_parent(self):
        self.item.update(Type="Series", Path="/library/Show", MediaSources=[])
        wrong = {"Id": "wrong", "Type": "Episode", "SeriesId": "other", "Path": "/library/Other/E01.strm",
                 "MediaSources": [{"Path": "http://source/other"}]}
        right = {**wrong, "Id": "right", "SeriesId": "movie", "Path": "/library/Show/E01.strm"}
        self.episodes = [wrong, right]
        self.assertEqual(repair.repair(self.get, self.post, self.tmdb, apply=True)["repaired"], 1)
        self.assertEqual(self.post.call_args.args[1]["SourceItemId"], "right")
        self.tmdb.assert_called_once_with("tv", "7")

    def test_known_language_physical_files_and_out_of_scope_sources_are_preserved(self):
        for change in ({"OriginalLanguage": "de"}, {"Path": "/library/Movie.mkv"},
                       {"Path": "/different/Movie.strm"},
                       {"MediaSources": [{"Path": "http://source:wrong/stream"}]},
                       {"MediaSources": [{"Path": "http://other/stream"}]}):
            with self.subTest(change=change):
                self.items = [{**self.item, **change}]
                self.assertEqual(repair.repair(self.get, self.post, self.tmdb, apply=True)["repaired"], 0)
        self.tmdb.assert_not_called()
        self.post.assert_not_called()

    def test_wrong_tmdb_identity_or_unconfirmed_update_is_not_accepted(self):
        self.tmdb.return_value = {"id": 8, "original_language": "ja"}
        with self.assertRaises(repair.Unavailable):
            repair.repair(self.get, self.post, self.tmdb, apply=True)
        self.post.assert_not_called()
        self.tmdb.return_value["id"] = 7
        self.post.return_value = {}
        self.post.side_effect = None
        with self.assertRaises(repair.Unavailable):
            repair.repair(self.get, self.post, self.tmdb, apply=True)

    def test_busy_or_active_viewers_defer_before_external_metadata_work(self):
        for field in ("Busy", "ViewerActive"):
            with self.subTest(field=field):
                self.status = {"OriginalLanguageRepair": True, field: True}
                self.assertTrue(repair.repair(self.get, self.post, self.tmdb, apply=True)["deferred"])
        self.tmdb.assert_not_called()
        self.post.assert_not_called()

    def test_limit_and_automatic_opt_in_prevent_unbounded_or_unrequested_writes(self):
        self.items.append({**copy.deepcopy(self.item), "Id": "second"})
        self.assertEqual(repair.repair(self.get, self.post, self.tmdb, apply=True, limit=1)["repaired"], 1)
        self.post.reset_mock()
        self.config["PreferEnglishWithOriginalFallback"] = False
        self.assertEqual(repair.repair(self.get, self.post, self.tmdb, apply=True, automatic=True)["inspected"], 0)
        self.post.assert_not_called()
        self.status = {}
        self.assertEqual(repair.repair(self.get, self.post, self.tmdb, apply=True, automatic=True)["inspected"], 0)

    def test_background_repairs_are_bounded_and_checkpointed(self):
        state = {}
        with patch.object(bridge, "JF_STRM_REPROBE", True), \
                patch.object(bridge, "_write_jf_metadata_state") as save, \
                patch.object(bridge.original_language, "repair", return_value={"repaired": 2}) as run:
            bridge._jf_original_language_work(state)
            bridge._jf_original_language_work(state)
        run.assert_called_once()
        self.assertEqual({key: value for key, value in run.call_args.kwargs.items() if key != "read_source"},
                         {"apply": True, "limit": 2, "automatic": True})
        with patch.object(bridge.original_language, "local_source", return_value="current") as read:
            self.assertEqual(run.call_args.kwargs["read_source"](self.item), "current")
            read.assert_called_once_with(self.item, bridge.STRMROOT, bridge.JF_STRM_ROOT)
        self.assertEqual(state["lastOriginalLanguageRepair"]["repaired"], 2)
        self.assertEqual(save.call_count, 2)

    def test_unknown_languages_still_count_against_the_external_work_limit(self):
        self.items.extend({**copy.deepcopy(self.item), "Id": str(index)} for index in range(5))
        self.tmdb.return_value = {"id": 7, "original_language": "xx"}
        result = repair.repair(self.get, self.post, self.tmdb, apply=True, limit=2)
        self.assertEqual(result["attempted"], 2)
        self.assertEqual(self.tmdb.call_count, 2)
        self.post.assert_not_called()

    def test_current_file_not_stale_cached_url_binds_the_repair(self):
        current = "http://source/current"
        result = repair.repair(self.get, self.post, self.tmdb, apply=True,
                               read_source=lambda item: current)
        self.assertEqual(result["repaired"], 1)
        self.assertEqual(self.post.call_args.args[1]["SourceRevision"], hashlib.sha256(current.encode()).hexdigest())

    def test_missing_or_disallowed_current_source_never_falls_back_to_cache(self):
        for current in (None, "http://other/source"):
            with self.subTest(current=current):
                result = repair.repair(self.get, self.post, self.tmdb, apply=True,
                                       read_source=lambda item: current)
                self.assertEqual(result["noSource"], 1)
        self.tmdb.assert_not_called()
        self.post.assert_not_called()

    def test_local_source_enforces_mapped_root_and_bounded_strm_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "engine"
            root.mkdir()
            source = root / "Movie.strm"
            source.write_text("\ufeffhttp://source/current\n", encoding="utf-8")
            read = lambda item: repair.local_source(item, root, "/library")
            self.assertEqual(read(self.item), "http://source/current")
            outside = Path(temporary) / "outside.strm"
            outside.write_text("http://source/outside\n")
            (root / "escape.strm").symlink_to(outside)
            for path in ("/other/Movie.strm", "/library/../outside.strm", "/library/escape.strm"):
                with self.subTest(path=path):
                    self.assertIsNone(read({**self.item, "Path": path}))
            source.write_text("http://source/current\n" + "x" * 8192)
            self.assertIsNone(read(self.item))


if __name__ == "__main__":
    unittest.main()
