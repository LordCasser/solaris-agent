import { Card, CardContent, CardHeader } from './ui/card';
import type { HeldInformation, HeldReview, Report } from '../../src/macro/types';

function safeHttpUrl(value: string) {
  try {
    const url = new URL(value);
    return url.protocol === 'http:' || url.protocol === 'https:' ? url.href : null;
  } catch {
    return null;
  }
}

function ExternalSource({ title, url }: { title: string; url: string }) {
  const href = safeHttpUrl(url);
  return href ? (
    <a href={href} target="_blank" rel="noopener noreferrer">{title}</a>
  ) : <span>{title}</span>;
}

function SourceList({
  sources,
  formatDate,
}: {
  sources: HeldInformation['sources'];
  formatDate: (n: number) => string;
}) {
  if (!sources.length) return null;
  return (
    <ul className="held-info-sources">
      {sources.map((source) => {
        const publishedAt = source.publishedAt ? Date.parse(source.publishedAt) : NaN;
        return (
          <li key={source.id}>
            <ExternalSource title={source.title} url={source.url} />
            <span className="held-source-date">
              {Number.isFinite(publishedAt)
                ? <time dateTime={source.publishedAt!}>发布时间（北京时间）：{formatDate(publishedAt)}</time>
                : '发布时间未提供'}
            </span>
          </li>
        );
      })}
    </ul>
  );
}

export function HeldInformationFeed({
  items,
  formatDate,
}: {
  items: HeldInformation[];
  formatDate: (n: number) => string;
}) {
  if (!items.length) return null;

  return (
    <Card className="research-card held-info-card">
      <CardHeader className="held-info-header">
        <h2 className="held-info-card-title">休市留档 · {items.length} 条 · 待复核</h2>
        <p className="held-info-intro">以下为休市期间留存的线索，尚未核实，不构成新简报。</p>
      </CardHeader>
      <CardContent className="held-info-list">
        {items.map((item) => (
          <article className="held-info-item" key={item.id}>
            <div className="held-info-heading">
              <div className="held-info-title-wrap">
                <h3>{item.headline}</h3>
                <span className="held-info-badge">待核实</span>
              </div>
              <span className="held-info-region muted">{item.region}</span>
            </div>
            <p className="held-info-detail" title={item.detail}>{item.detail}</p>
            <div className="held-info-meta">
              <span>留档于（北京时间）{formatDate(item.recordedAt)}</span>
            </div>
            <SourceList sources={item.sources} formatDate={formatDate} />
          </article>
        ))}
      </CardContent>
    </Card>
  );
}

const reactionLabels: Record<HeldReview['reaction'], string> = {
  consistent: '走势与假设方向一致',
  not_observed: '未见对应反应',
  insufficient: '缺少新行情',
};

function formatPrice(value: number, fractionDigits: number) {
  return new Intl.NumberFormat('zh-CN', {
    minimumFractionDigits: fractionDigits,
    maximumFractionDigits: fractionDigits,
  }).format(value);
}

function priceFractionDigits(quote: Report['snapshot']['quotes'][number]) {
  const instrument = `${quote.symbol} ${quote.name} ${quote.instrument}`.toLowerCase();
  return quote.group === 'fx' || /copper|\bcu\b|铜/.test(instrument) ? 4 : 2;
}

export function HeldReviewPanel({
  report,
  formatDate,
}: {
  report: Report;
  formatDate: (n: number) => string;
}) {
  const reviews = report.heldReviews ?? [];
  if (!reviews.length) return null;

  const informationById = new Map((report.snapshot.heldInformation ?? []).map((item) => [item.id, item]));
  const observations = report.snapshot.reopeningObservations ?? [];
  const quotesBySymbol = new Map(report.snapshot.quotes.map((quote) => [quote.symbol, quote]));

  return (
    <Card className="research-card held-review-card">
      <CardHeader className="held-review-header">
        <h2 className="held-info-card-title">休市线索的开市行情反应</h2>
        <p className="held-info-intro">报告引用的留档信息及其后续行情观察。</p>
      </CardHeader>
      <CardContent className="held-review-list">
        {reviews.map((review) => {
          const information = informationById.get(review.informationId);
          const reactions = review.symbols.flatMap((symbol) => {
            const observation = observations.find((item) => item.informationId === review.informationId && item.symbol === symbol);
            const quote = quotesBySymbol.get(symbol);
            return observation && quote ? [{ observation, quote }] : [];
          });
          return (
            <article className="held-review-item" key={review.informationId}>
              <div className="held-review-heading">
                <h3>{information?.headline ?? review.informationId}</h3>
                <span className="held-info-badge">事实待核实</span>
              </div>
              {information && <SourceList sources={information.sources} formatDate={formatDate} />}
              <p className="held-review-reaction">{reactionLabels[review.reaction]}</p>
              <p className="held-review-analysis">{review.analysis}</p>
              {review.reaction === 'insufficient' && <p className="held-review-pending">尚待新行情。</p>}
              {reactions.length > 0 && (
                <ul className="held-review-quotes">
                  {reactions.map(({ observation, quote }) => (
                    <li key={`${observation.informationId}-${observation.symbol}`}>
                      <div className="held-review-quote-top">
                        <strong>{quote.name}（{quote.symbol}）</strong>
                        <span className="numeric">{formatPrice(observation.baselinePrice, priceFractionDigits(quote))} → {formatPrice(quote.price, priceFractionDigits(quote))} {quote.unit ?? quote.currency}</span>
                        <span className={`numeric ${observation.changePct > 0 ? 'positive' : observation.changePct < 0 ? 'negative' : ''}`}>
                          {observation.changePct > 0 ? '+' : ''}{formatPrice(observation.changePct, 2)}%
                        </span>
                      </div>
                      <div className="held-review-quote-meta muted">
                        <span>参考价（北京时间）{formatDate(observation.baselineAt)}</span>
                        <span>行情（北京时间）{formatDate(quote.asOf)}</span>
                        <ExternalSource title={quote.sourceName ?? '行情来源'} url={quote.sourceUrl} />
                      </div>
                    </li>
                  ))}
                </ul>
              )}
            </article>
          );
        })}
        <p className="held-review-caveat">行情反应不是事实核实，也不构成因果证明。</p>
      </CardContent>
    </Card>
  );
}
