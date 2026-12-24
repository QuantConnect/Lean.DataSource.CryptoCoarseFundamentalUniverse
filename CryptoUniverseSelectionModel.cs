/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License"); 
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections.Generic;
using Python.Runtime;
using QuantConnect.DataSource;
using QuantConnect.Algorithm;
using QuantConnect.Algorithm.Framework.Selection;

namespace QuantConnect.Data.UniverseSelection
{
    /// <summary>
    /// Defines a universe selection model that reads crypto universe data.
    /// </summary>
    public class CryptoUniverseSelectionModel : UniverseSelectionModel
    {
        private readonly string _market;
        private readonly UniverseSettings _universeSettings;
        private readonly Func<IEnumerable<CryptoUniverse>, IEnumerable<Symbol>> _selector;
        private Universe _universe;

        /// <summary>
        /// Initializes a new instance of the <see cref="CryptoUniverseSelectionModel"/> class
        /// </summary>
        /// <param name="market">The target crypto market</param>
        /// <param name="universeSettings">The settings used when adding symbols to the algorithm, specify null to use algorithm.UniverseSettings</param>
        public CryptoUniverseSelectionModel(string market, UniverseSettings universeSettings = null)
        {
            _market = market;
            _universeSettings = universeSettings;
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="CryptoUniverseSelectionModel"/> class
        /// </summary>
        /// <param name="market">The target crypto market</param>
        /// <param name="selector">Selects symbols from the provided crypto universe data</param>
        /// <param name="universeSettings">The settings used when adding symbols to the algorithm, specify null to use algorithm.UniverseSettings</param>
        public CryptoUniverseSelectionModel(string market, Func<IEnumerable<CryptoUniverse>, IEnumerable<Symbol>> selector, UniverseSettings universeSettings = null)
            : this(market, universeSettings)
        {
            _selector = selector;
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="CryptoUniverseSelectionModel"/> class
        /// </summary>
        /// <param name="market">The target crypto market</param>
        /// <param name="selector">Selects symbols from the provided crypto universe data</param>
        /// <param name="universeSettings">The settings used when adding symbols to the algorithm, specify null to use algorithm.UniverseSettings</param>
        public CryptoUniverseSelectionModel(string market, PyObject selector, UniverseSettings universeSettings = null)
            : this(market, universeSettings)
        {
            // Python resolves (market, universe_settings) to this overload
            if (selector.TryConvert(out UniverseSettings settings))
            {
                _universeSettings = settings;
                return;
            }
            _selector = selector.ConvertPythonUniverseFilterFunction<CryptoUniverse>();
        }

        /// <summary>
        /// Creates a new crypto universe using this class's selection function
        /// </summary>
        /// <param name="algorithm">The algorithm instance to create universes for</param>
        /// <returns>The universe defined by this model</returns>
        public override IEnumerable<Universe> CreateUniverses(QCAlgorithm algorithm)
        {
            // The framework disposes of a universe once this method stops returning it, so keep the same one across refreshes
            _universe ??= new CryptoUniverseFactory(_market, _universeSettings ?? algorithm.UniverseSettings, data => Select(algorithm, data));
            return new[] { _universe };
        }

        /// <summary>
        /// Defines the crypto universe selection function
        /// </summary>
        /// <param name="algorithm">The algorithm instance</param>
        /// <param name="data">The crypto universe data used to perform filtering</param>
        /// <returns>An enumerable of symbols passing the filter</returns>
        public virtual IEnumerable<Symbol> Select(QCAlgorithm algorithm, IEnumerable<CryptoUniverse> data)
        {
            // Check if this method was overridden in Python
            if (TryInvokePythonOverride(nameof(Select), out IEnumerable<Symbol> result, algorithm, data))
            {
                return result;
            }

            if (_selector == null)
            {
                throw new NotImplementedException("If inheriting, please override the 'Select' function, else provide it as a constructor parameter");
            }
            return _selector(data);
        }
    }
}
