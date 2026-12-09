/*
 * Drishti Lake · Delta, Iceberg and plain files, loaded and read as one lake.
 *
 * Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>.
 * All rights reserved.
 *
 * PROPRIETARY AND CONFIDENTIAL.
 *
 * This file is the confidential and proprietary property of Ashutosh Sinha.
 * Unauthorised copying, use, modification, distribution or disclosure of this
 * file, via any medium, is strictly prohibited except with the express prior
 * written permission of the copyright holder.
 *
 * See the LICENSE file in the root of this repository for the full terms.
 */
/**
 * The lake configuration (docs/architecture/DATA_ARCHITECTURE.md, docs/guides/DATA_LAKE_GUIDE.md): {@code config/lakes/<lake>.yaml}, one file per
 * lake, describes where the lake is and every table in it, and every writer and reader refers to it.
 *
 * <p><b>Why in the lake core.</b> Its consumers sit on both sides of the plugin boundary and at both ends of the build: the parallel
 * loader and the data inbox (drishti-lakeload, the loader run alone as a command), the source registry that hands every connector its
 * settings (drishti-engine), the in-memory lake (drishti-lakeload), the server's Admin page, and the Python tools through
 * {@link com.ash.drishtiplatform.lake.config.LakesCli}. drishti-api has no YAML reader and must stay dependency-free. So the reader lives once in
 * the lake core (drishti-lakeio, beside the lake file access every lake engine shares), with Jackson as the only library it touches: the
 * Python tools call {@code LakesCli} for the JSON of a lake rather than keeping a second reader with its own rules.
 *
 * <ul>
 *   <li>{@link com.ash.drishtiplatform.lake.config.Lakes} reads and checks the folder; {@link com.ash.drishtiplatform.lake.config.Lake} and
 *       {@link com.ash.drishtiplatform.lake.config.LakeTable} are what it holds.</li>
 *   <li>{@link com.ash.drishtiplatform.lake.config.ConnectorLake} gives a Delta or Iceberg connector that names {@code lake:} the settings its
 *       plugin reads, at the one point all connector settings pass.</li>
 *   <li>{@link com.ash.drishtiplatform.lake.config.PackEntry} is a pack's recommended entry (L2); {@link com.ash.drishtiplatform.lake.config.LakeFiles}
 *       copies it into a lake file once, and migrates old connector files (L4).</li>
 *   <li>{@link com.ash.drishtiplatform.lake.config.LakeCheck} compares a lake file with the tables on disk.</li>
 * </ul>
 */
package com.ash.drishtiplatform.lake.config;
