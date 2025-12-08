import pandas as pd
import ast
import plotly.express as px
import plotly.figure_factory as ff
import plotly.io as pio

def parse_inrow_cooler_data(file_path):
    data = []
    with open(file_path, 'r') as f:
        next(f) # skip header
        for line in f:
            try:
                d = ast.literal_eval(line)
                for timestamp, values in d.items():
                    row = {'timestamp': timestamp}
                    for item in values:
                        for key, val in item.items():
                            row[key] = val
                    data.append(row)
            except (ValueError, SyntaxError):
                # Skip lines that are not valid dictionaries
                pass
    return pd.DataFrame(data)

def parse_netbotz_data(file_path):
    data = []
    with open(file_path, 'r') as f:
        next(f) # skip header
        for line in f:
            try:
                d = ast.literal_eval(line)
                for timestamp, values in d.items():
                    row = {'timestamp': timestamp}
                    for item in values:
                        for key, val in item.items():
                            if key != 'Temperature (1)':
                                row[key] = val
                    data.append(row)
            except (ValueError, SyntaxError):
                # Skip lines that are not valid dictionaries
                pass
    return pd.DataFrame(data)

# Sensor Data EDA
df_inrow_opened = parse_inrow_cooler_data('data/previousDesign/inrow_cooler_sensor_door_opened.txt')
df_netbotz_opened = parse_netbotz_data('data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt')
df_opened = pd.merge(df_inrow_opened, df_netbotz_opened, on='timestamp')
print('Previous Design Sensor Data:')
print(df_opened.head())

df_inrow_closed = parse_inrow_cooler_data('data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt')
df_netbotz_closed = parse_netbotz_data('data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt')
df_closed = pd.merge(df_inrow_closed, df_netbotz_closed, on='timestamp')
print('Retrofitted Design Sensor Data:')
print(df_closed.head())

temp_cols_opened = [col for col in df_opened.columns if 'Temperature' in col]
temp_cols_closed = [col for col in df_closed.columns if 'Temperature' in col]

print('\nSummary statistics for temperature columns in previous design:')
print(df_opened[temp_cols_opened].describe())

print('\nSummary statistics for temperature columns in retrofitted design:')
print(df_closed[temp_cols_closed].describe())

# Box Plots
fig = px.box(df_opened[temp_cols_opened], title='Temperature Distribution - Previous Design (Sensors)')
pio.write_html(fig, 'previous_design_temps.html')

fig = px.box(df_closed[temp_cols_closed], title='Temperature Distribution - Retrofitted Design (Sensors)')
pio.write_html(fig, 'retrofitted_design_temps.html')

# Layout Data EDA
df_layout_previous = pd.read_csv('experimental/previousDesign/layout.csv')
print('\nPrevious Design Layout (Experimental):')
print(df_layout_previous.head())
print(df_layout_previous.describe())

df_layout_retrofitted = pd.read_csv('experimental/retrofittedDesign/layout.csv')
print('\nRetrofitted Design Layout (Experimental):')
print(df_layout_retrofitted.head())
print(df_layout_retrofitted.describe())

print('\nTotal Power Consumption (Previous Design - Experimental):', df_layout_previous['pwrConsumption'].sum())
print('Total Power Consumption (Retrofitted Design - Experimental):', df_layout_retrofitted['pwrConsumption'].sum())

df_layout_fictious_previous = pd.read_csv('fictiousScenarios/previousDesign/layout.csv')
print('\nPrevious Design Layout (Fictious):')
print(df_layout_fictious_previous.head())
print(df_layout_fictious_previous.describe())

df_layout_fictious_retrofitted = pd.read_csv('fictiousScenarios/retrofittedDesign/layout.csv')
print('\nRetrofitted Design Layout (Fictious):')
print(df_layout_fictious_retrofitted.head())
print(df_layout_fictious_retrofitted.describe())

print('\nTotal Power Consumption (Previous Design - Fictious):', df_layout_fictious_previous['pwrConsumption'].sum())
print('Total Power Consumption (Retrofitted Design - Fictious):', df_layout_fictious_retrofitted['pwrConsumption'].sum())

# Post-processing EDA
df_probes_T = pd.read_csv('postProcess/postProcessing/probes/0/T.csv', header=None)
num_probes = len(df_probes_T.columns) - 1
df_probes_T.columns = ['Time'] + [f'Probe_{i+1}' for i in range(num_probes)]
print('\nPost-processing Probes Data (Temperature):')
print(df_probes_T.head())
print(df_probes_T.describe())

fig = px.line(df_probes_T, x='Time', y=df_probes_T.columns[1:], title='Temperature at Probes over Time')
pio.write_html(fig, 'probes_temperature_over_time.html')

# In-depth sensor data analysis
# Correlation Heatmaps
corr_opened = df_opened[temp_cols_opened].corr()
fig = ff.create_annotated_heatmap(z=corr_opened.values, x=list(corr_opened.columns), y=list(corr_opened.index), annotation_text=corr_opened.round(2).values, showscale=True)
fig.update_layout(title_text='Correlation Heatmap - Previous Design (Sensors)')
pio.write_html(fig, 'correlation_heatmap_previous_design.html')

corr_closed = df_closed[temp_cols_closed].corr()
fig = ff.create_annotated_heatmap(z=corr_closed.values, x=list(corr_closed.columns), y=list(corr_closed.index), annotation_text=corr_closed.round(2).values, showscale=True)
fig.update_layout(title_text='Correlation Heatmap - Retrofitted Design (Sensors)')
pio.write_html(fig, 'correlation_heatmap_retrofitted_design.html')

# Histograms
fig = px.histogram(df_opened[temp_cols_opened], title='Temperature Histograms - Previous Design (Sensors)')
pio.write_html(fig, 'temperature_histograms_previous_design.html')

fig = px.histogram(df_closed[temp_cols_closed], title='Temperature Histograms - Retrofitted Design (Sensors)')
pio.write_html(fig, 'temperature_histograms_retrofitted_design.html')