import React, { useEffect, useMemo, useState } from 'react';
import {
  View,
  Text,
  ScrollView,
  TouchableOpacity,
  StyleSheet,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { Ionicons } from '@expo/vector-icons';
import { useCalendarStore } from '@/store/useCalendarStore';
import { useTheme } from '@/hooks/useTheme';
import { EventModal } from '@/components/calendar/EventModal';
import {
  getWeekDates,
  getMonthDates,
  formatTime,
  getDuration,
  DAYS_ES,
  MONTHS_ES,
  isToday,
  addDays,
  todayStr,
} from '@/utils/dateUtils';
import type { CalendarView, CalendarEvent } from '@/types';

export default function CalendarScreen() {
  const { colors } = useTheme();
  const { events, load, selectedDate, setSelectedDate, view, setView, addEvent, updateEvent, deleteEvent, getEventsForDate, getEventsForDateRange, hasConflict } = useCalendarStore();
  const [modalVisible, setModalVisible] = useState(false);
  const [editingEvent, setEditingEvent] = useState<CalendarEvent | undefined>();

  useEffect(() => { load(); }, []);

  const today = todayStr();
  const currentDate = new Date(selectedDate + 'T00:00:00');

  const weekDates = useMemo(() => getWeekDates(selectedDate), [selectedDate]);

  const monthDates = useMemo(() => {
    return getMonthDates(currentDate.getFullYear(), currentDate.getMonth());
  }, [currentDate.getFullYear(), currentDate.getMonth()]);

  const dayEvents = useMemo(() => getEventsForDate(selectedDate), [events, selectedDate]);

  const weekEventMap = useMemo(() => {
    const map: Record<string, boolean> = {};
    weekDates.forEach((d) => { map[d] = getEventsForDate(d).length > 0; });
    return map;
  }, [events, weekDates]);

  const monthEventMap = useMemo(() => {
    const map: Record<string, boolean> = {};
    monthDates.forEach((d) => { if (d) map[d] = getEventsForDate(d).length > 0; });
    return map;
  }, [events, monthDates]);

  const navigateWeek = (direction: -1 | 1) => {
    setSelectedDate(addDays(selectedDate, direction * 7));
  };

  const navigateMonth = (direction: -1 | 1) => {
    const d = new Date(currentDate);
    d.setMonth(d.getMonth() + direction);
    setSelectedDate(d.toISOString().split('T')[0]);
  };

  const openCreateModal = () => {
    setEditingEvent(undefined);
    setModalVisible(true);
  };

  const openEditModal = (event: CalendarEvent) => {
    setEditingEvent(event);
    setModalVisible(true);
  };

  const handleSave = (data: Omit<CalendarEvent, 'id'>) => {
    if (editingEvent) {
      updateEvent(editingEvent.id, data);
    } else {
      addEvent(data);
    }
  };

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
      {/* Header */}
      <View style={[styles.header, { borderBottomColor: colors.border }]}>
        <View>
          <Text style={[styles.monthYear, { color: colors.text }]}>
            {MONTHS_ES[currentDate.getMonth()]} {currentDate.getFullYear()}
          </Text>
        </View>
        <View style={styles.headerRight}>
          <View style={[styles.viewTabs, { backgroundColor: colors.borderSubtle }]}>
            {(['day', 'week', 'month'] as CalendarView[]).map((v) => (
              <TouchableOpacity
                key={v}
                onPress={() => setView(v)}
                style={[
                  styles.viewTab,
                  view === v && { backgroundColor: colors.surface },
                ]}
              >
                <Text
                  style={[
                    styles.viewTabText,
                    { color: view === v ? colors.primary : colors.textSecondary },
                  ]}
                >
                  {v === 'day' ? 'Día' : v === 'week' ? 'Sem' : 'Mes'}
                </Text>
              </TouchableOpacity>
            ))}
          </View>
          <TouchableOpacity
            onPress={openCreateModal}
            style={[styles.addBtn, { backgroundColor: colors.primary }]}
          >
            <Ionicons name="add" size={20} color="#fff" />
          </TouchableOpacity>
        </View>
      </View>

      <ScrollView showsVerticalScrollIndicator={false}>
        {/* Week nav */}
        {view !== 'month' && (
          <View style={styles.weekNav}>
            <TouchableOpacity onPress={() => navigateWeek(-1)}>
              <Ionicons name="chevron-back" size={20} color={colors.textSecondary} />
            </TouchableOpacity>
            <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={styles.weekStrip}>
              {weekDates.map((d) => {
                const dayDate = new Date(d + 'T00:00:00');
                const selected = d === selectedDate;
                const todayDay = isToday(d);
                const hasEv = weekEventMap[d];
                return (
                  <TouchableOpacity
                    key={d}
                    onPress={() => setSelectedDate(d)}
                    style={[
                      styles.dayChip,
                      selected && { backgroundColor: colors.primary },
                    ]}
                  >
                    <Text style={[styles.dayName, { color: selected ? '#fff' : colors.textSecondary }]}>
                      {DAYS_ES[dayDate.getDay()]}
                    </Text>
                    <Text style={[styles.dayNum, { color: selected ? '#fff' : todayDay ? colors.primary : colors.text }]}>
                      {dayDate.getDate()}
                    </Text>
                    {hasEv && <View style={[styles.dot, { backgroundColor: selected ? '#fff' : colors.primary }]} />}
                  </TouchableOpacity>
                );
              })}
            </ScrollView>
            <TouchableOpacity onPress={() => navigateWeek(1)}>
              <Ionicons name="chevron-forward" size={20} color={colors.textSecondary} />
            </TouchableOpacity>
          </View>
        )}

        {/* Month grid */}
        {view === 'month' && (
          <View style={styles.monthContainer}>
            <View style={styles.monthNav}>
              <TouchableOpacity onPress={() => navigateMonth(-1)}>
                <Ionicons name="chevron-back" size={22} color={colors.textSecondary} />
              </TouchableOpacity>
              <TouchableOpacity onPress={() => navigateMonth(1)}>
                <Ionicons name="chevron-forward" size={22} color={colors.textSecondary} />
              </TouchableOpacity>
            </View>
            <View style={styles.dayHeaders}>
              {DAYS_ES.map((d) => (
                <Text key={d} style={[styles.dayHeader, { color: colors.textSecondary }]}>{d}</Text>
              ))}
            </View>
            <View style={styles.monthGrid}>
              {monthDates.map((d, i) => {
                if (!d) return <View key={`empty-${i}`} style={styles.monthCell} />;
                const sel = d === selectedDate;
                const tod = isToday(d);
                const hasEv = monthEventMap[d];
                return (
                  <TouchableOpacity
                    key={d}
                    onPress={() => { setSelectedDate(d); setView('day'); }}
                    style={[
                      styles.monthCell,
                      sel && { backgroundColor: colors.primary, borderRadius: 10 },
                    ]}
                  >
                    <Text
                      style={[
                        styles.monthCellText,
                        { color: sel ? '#fff' : tod ? colors.primary : colors.text },
                        tod && !sel && styles.todayText,
                      ]}
                    >
                      {new Date(d + 'T00:00:00').getDate()}
                    </Text>
                    {hasEv && <View style={[styles.dot, { backgroundColor: sel ? '#fff' : colors.primary }]} />}
                  </TouchableOpacity>
                );
              })}
            </View>
          </View>
        )}

        {/* Day events */}
        <View style={styles.eventsSection}>
          {dayEvents.length === 0 ? (
            <View style={styles.emptyDay}>
              <Text style={styles.emptyEmoji}>📅</Text>
              <Text style={[styles.emptyText, { color: colors.textSecondary }]}>
                No hay eventos para este día
              </Text>
              <TouchableOpacity onPress={openCreateModal}>
                <Text style={[styles.addLink, { color: colors.primary }]}>+ Agregar evento</Text>
              </TouchableOpacity>
            </View>
          ) : (
            dayEvents.map((event) => (
              <TouchableOpacity
                key={event.id}
                onPress={() => openEditModal(event)}
                style={[styles.eventCard, { backgroundColor: colors.surface, borderColor: colors.border }]}
                activeOpacity={0.7}
              >
                <View style={[styles.eventBar, { backgroundColor: event.color }]} />
                <View style={styles.eventContent}>
                  <Text style={[styles.eventTitle, { color: colors.text }]}>{event.title}</Text>
                  <Text style={[styles.eventTime, { color: colors.textSecondary }]}>
                    {formatTime(event.startDate)} – {formatTime(event.endDate)} · {getDuration(event.startDate, event.endDate)}
                  </Text>
                  {event.location && (
                    <Text style={[styles.eventLocation, { color: colors.textTertiary }]}>
                      📍 {event.location}
                    </Text>
                  )}
                </View>
              </TouchableOpacity>
            ))
          )}
        </View>
        <View style={{ height: 80 }} />
      </ScrollView>

      <EventModal
        visible={modalVisible}
        event={editingEvent}
        initialDate={selectedDate}
        onClose={() => setModalVisible(false)}
        onSave={handleSave}
        onDelete={deleteEvent}
        hasConflict={hasConflict}
      />
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safe: { flex: 1 },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    paddingHorizontal: 20,
    paddingVertical: 12,
    borderBottomWidth: 1,
  },
  monthYear: { fontSize: 20, fontWeight: '700', letterSpacing: -0.3 },
  headerRight: { flexDirection: 'row', alignItems: 'center', gap: 10 },
  viewTabs: { flexDirection: 'row', borderRadius: 8, padding: 2 },
  viewTab: { paddingHorizontal: 10, paddingVertical: 5, borderRadius: 7 },
  viewTabText: { fontSize: 12, fontWeight: '600' },
  addBtn: { width: 32, height: 32, borderRadius: 10, alignItems: 'center', justifyContent: 'center' },
  weekNav: { flexDirection: 'row', alignItems: 'center', paddingHorizontal: 12, paddingVertical: 8 },
  weekStrip: { paddingHorizontal: 4, gap: 4 },
  dayChip: { alignItems: 'center', paddingHorizontal: 10, paddingVertical: 8, borderRadius: 12, minWidth: 44 },
  dayName: { fontSize: 11, fontWeight: '500', marginBottom: 3 },
  dayNum: { fontSize: 16, fontWeight: '700' },
  dot: { width: 4, height: 4, borderRadius: 2, marginTop: 3 },
  monthContainer: { paddingHorizontal: 16 },
  monthNav: { flexDirection: 'row', justifyContent: 'flex-end', gap: 8, paddingVertical: 8 },
  dayHeaders: { flexDirection: 'row' },
  dayHeader: { flex: 1, textAlign: 'center', fontSize: 11, fontWeight: '600', paddingVertical: 8 },
  monthGrid: { flexDirection: 'row', flexWrap: 'wrap' },
  monthCell: { width: `${100 / 7}%`, alignItems: 'center', paddingVertical: 10 },
  monthCellText: { fontSize: 14, fontWeight: '500' },
  todayText: { fontWeight: '700' },
  eventsSection: { paddingHorizontal: 16, paddingTop: 12, gap: 10 },
  emptyDay: { alignItems: 'center', paddingVertical: 40, gap: 8 },
  emptyEmoji: { fontSize: 40 },
  emptyText: { fontSize: 14 },
  addLink: { fontSize: 15, fontWeight: '600' },
  eventCard: {
    flexDirection: 'row',
    borderRadius: 14,
    borderWidth: 1,
    overflow: 'hidden',
  },
  eventBar: { width: 4 },
  eventContent: { flex: 1, padding: 14, gap: 4 },
  eventTitle: { fontSize: 15, fontWeight: '600' },
  eventTime: { fontSize: 12 },
  eventLocation: { fontSize: 12 },
});
